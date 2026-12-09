//  Copyright (c) 2023 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package zap

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"
	"sync/atomic"
	"unsafe"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	seg "github.com/blevesearch/scorch_segment_api/v2"
	"github.com/glycerine/vellum"
)

func init() {
	registerSegmentSection(SectionInvertedTextIndex, &invertedTextIndexSection{})
}

type invertedTextIndexSection struct {
}

// This function checks whether the inverted text index section should avoid processing
// a particular field, preventing unnecessary work if another section will handle it.
//
// NOTE: The exclusion check is applicable only to the InvertedTextIndexSection
// because it serves as a catch-all section. This section processes every field
// unless explicitly excluded, similar to a "default" case in a switch statement.
// Other sections, such as VectorSection and SynonymSection, rely on inclusion
// checks to process only specific field types (e.g., index.VectorField or
// index.SynonymField). Any new section added in the future must define its
// special field type and inclusion logic explicitly.
var isFieldExcludedFromInvertedTextIndexSection = func(field index.Field) bool {
	for _, excludeField := range invertedTextIndexSectionExclusionChecks {
		if excludeField(field) {
			// atleast one section has agreed to exclude this field
			// from inverted text index section processing and has
			// agreed to process it independently
			return true
		}
	}
	// no section has excluded this field from inverted index processing
	// so it should be processed by the inverted index section
	return false
}

// List of checks to determine if a field is excluded from the inverted text index section
var invertedTextIndexSectionExclusionChecks = make([]func(field index.Field) bool, 0)

func (i *invertedTextIndexSection) Process(opaque map[int]resetable, docNum uint32, field index.Field, fieldID uint16) {
	if !isFieldExcludedFromInvertedTextIndexSection(field) {
		io := i.getInvertedIndexOpaque(opaque)
		io.process(field, fieldID, docNum)
	}
}

func (i *invertedTextIndexSection) Persist(opaque map[int]resetable, w *FileWriter) error {
	io := i.getInvertedIndexOpaque(opaque)
	return io.writeDicts(w)
}

func (i *invertedTextIndexSection) AddrForField(opaque map[int]resetable, fieldID int) int {
	io := i.getInvertedIndexOpaque(opaque)
	return io.fieldAddrs[fieldID]
}

func mergeAndPersistInvertedSection(segments []*SegmentBase, dropsIn []*roaring.Bitmap,
	fieldsInv []string, fieldsMap map[string]uint16, fieldsOptions map[string]index.FieldIndexingOptions,
	fieldsSame bool, newDocNumsIn [][]uint64, newSegDocCount uint64, chunkMode uint32, w *FileWriter,
	closeCh chan struct{}, locFmt locFormat) (map[int]int, error) {
	var bufMaxVarintLen64 []byte = make([]byte, binary.MaxVarintLen64)
	var bufLoc []byte
	var mlw locRunWriter

	// the merge keeps no bitmap built from these past its next read: they
	// may reuse their scratch (readDocs)
	postings, cardPL := &PostingsList{mergeScratch: true}, &PostingsList{mergeScratch: true}
	var postItr *PostingsIterator

	fieldAddrs := make(map[int]int)
	dictOffsets := make([]uint64, len(fieldsInv))
	fieldDvLocsStart := make([]uint64, len(fieldsInv))
	fieldDvLocsEnd := make([]uint64, len(fieldsInv))

	// copying data directly is safe only if there are no
	// file callbacks that might modify the data in all
	// of the involved segments and the current writer
	copyFlag := true
	for _, segment := range segments {
		if segment.fileReader.id != "" {
			copyFlag = false
			break
		}
	}
	if w.id != "" {
		copyFlag = false
	}
	// location bytes copy only between segments of the same format
	for _, segment := range segments {
		if segment.locFmt != locFmt {
			copyFlag = false
			break
		}
	}

	// these int coders are initialized with chunk size 1024
	// however this will be reset to the correct chunk size
	// while processing each individual field-term section
	tfEncoder := newChunkedIntCoder(1024, newSegDocCount-1)
	locEncoder := newChunkedIntCoder(1024, newSegDocCount-1)

	var vellumBuf bytes.Buffer
	newVellum, err := vellum.New(&vellumBuf, vellumBuilderOpts)
	if err != nil {
		return nil, err
	}

	newRoaring := roaring.NewBitmap()
	newDocNums := make([][]uint64, 0, len(segments))
	drops := make([]*roaring.Bitmap, 0, len(segments))
	dicts := make([]*Dictionary, 0, len(segments))
	itrs := make([]vellum.Iterator, 0, len(segments))
	segmentsInFocus := make([]*SegmentBase, 0, len(segments))
	// for each field
	for fieldID, fieldName := range fieldsInv {
		// collect FST iterators from all active segments for this field
		newDocNums = newDocNums[:0]
		drops = drops[:0]
		dicts = dicts[:0]
		itrs = itrs[:0]
		segmentsInFocus = segmentsInFocus[:0]
		for segmentI, segment := range segments {
			// check for the closure in meantime
			if isClosed(closeCh) {
				return nil, seg.ErrClosed
			}
			// early exit if the field's index option is false
			if !fieldsOptions[fieldName].IsIndexed() {
				continue
			}

			dict, err2 := segment.dictionary(fieldName)
			if err2 != nil {
				return nil, err2
			}
			if dict != nil && dict.fst != nil {
				itr, err2 := dict.fst.Iterator(nil, nil)
				if err2 != nil && err2 != vellum.ErrIteratorDone {
					return nil, err2
				}
				if itr != nil {
					newDocNums = append(newDocNums, newDocNumsIn[segmentI])
					if dropsIn[segmentI] != nil && !dropsIn[segmentI].IsEmpty() {
						drops = append(drops, dropsIn[segmentI])
					} else {
						drops = append(drops, nil)
					}
					dicts = append(dicts, dict)
					itrs = append(itrs, itr)
					segmentsInFocus = append(segmentsInFocus, segment)
				}
			}
		}

		var prevTerm []byte

		newRoaring.Clear()

		var lastDocNum, lastFreq, lastNorm uint64

		// determines whether to use "1-hit" encoding optimization
		// when a term appears in only 1 doc, with no loc info,
		// has freq of 1, and the docNum fits into 31-bits
		use1HitEncoding := func(termCardinality uint64) (bool, uint64, uint64) {
			if termCardinality == uint64(1) && locEncoder.FinalSize() <= 0 {
				docNum := uint64(newRoaring.Minimum())
				if under32Bits(docNum) && docNum == lastDocNum && lastFreq == 1 {
					return true, docNum, lastNorm
				}
			}
			return false, 0, 0
		}

		finishTerm := func(term []byte) error {
			tfEncoder.Close()
			locEncoder.Close()

			postingsOffset, err := writePostings(newRoaring,
				tfEncoder, locEncoder, use1HitEncoding, w, bufMaxVarintLen64)
			if err != nil {
				return err
			}

			if postingsOffset > 0 {
				err = newVellum.Insert(term, postingsOffset)
				if err != nil {
					return err
				}
			}

			newRoaring.Clear()

			tfEncoder.Reset()
			locEncoder.Reset()

			lastDocNum = 0
			lastFreq = 0
			lastNorm = 0

			return nil
		}

		enumerator, err := newEnumerator(itrs)

		for err == nil {
			term, itrI, postingsOffset := enumerator.Current()

			if !bytes.Equal(prevTerm, term) {
				// check for the closure in meantime
				if isClosed(closeCh) {
					return nil, seg.ErrClosed
				}

				// if the term changed, write out the info collected
				// for the previous term
				err = finishTerm(prevTerm)
				if err != nil {
					return nil, err
				}
			}
			if !bytes.Equal(prevTerm, term) || prevTerm == nil {
				// compute cardinality of field-term in new seg
				var newCard uint64
				lowItrIdxs, lowItrVals := enumerator.GetLowIdxsAndValues()
				for i, idx := range lowItrIdxs {
					// one list, read again for each (only its count is kept)
					cardPL, err = dicts[idx].postingsListFromOffset(lowItrVals[i], drops[idx], cardPL)
					if err != nil {
						return nil, err
					}
					newCard += cardPL.Count()
				}
				// compute correct chunk size with this
				chunkSize, err := getChunkSize(chunkMode, newCard, newSegDocCount)
				if err != nil {
					return nil, err
				}
				// update encoders chunk
				tfEncoder.SetChunkSize(chunkSize, newSegDocCount-1)
				locEncoder.SetChunkSize(chunkSize, newSegDocCount-1)
			}

			postings, err = dicts[itrI].postingsListFromOffset(
				postingsOffset, drops[itrI], postings)
			if err != nil {
				return nil, err
			}

			postItr = postings.iterator(true, true, true, postItr)

			// can only safely copy data if all segments have same fields and all have an empty
			// writer id (i.e. no callbacks)
			if fieldsSame && copyFlag {
				// can optimize by copying freq/norm/loc bytes directly
				lastDocNum, lastFreq, lastNorm, err = mergeTermFreqNormLocsByCopying(
					term, postItr, newDocNums[itrI], newRoaring,
					tfEncoder, locEncoder)
			} else {
				lastDocNum, lastFreq, lastNorm, bufLoc, err = mergeTermFreqNormLocs(
					fieldsMap, term, postItr, newDocNums[itrI], newRoaring,
					tfEncoder, locEncoder, bufLoc, locFmt, uint64(fieldID), &mlw)
			}
			if err != nil {
				return nil, err
			}

			prevTerm = prevTerm[:0] // copy to prevTerm in case Next() reuses term mem
			prevTerm = append(prevTerm, term...)

			err = enumerator.Next()
		}
		if err != vellum.ErrIteratorDone {
			return nil, err
		}
		// close the enumerator to free the underlying iterators
		err = enumerator.Close()
		if err != nil {
			return nil, err
		}

		err = finishTerm(prevTerm)
		if err != nil {
			return nil, err
		}

		dictOffset := uint64(w.Count())

		err = newVellum.Close()
		if err != nil {
			return nil, err
		}
		vellumData := w.process(vellumBuf.Bytes())

		// write out the length of the vellum data
		n := binary.PutUvarint(bufMaxVarintLen64, uint64(len(vellumData)))
		_, err = w.Write(bufMaxVarintLen64[:n])
		if err != nil {
			return nil, err
		}

		// write this vellum to disk
		_, err = w.Write(vellumData)
		if err != nil {
			return nil, err
		}

		dictOffsets[fieldID] = dictOffset

		fieldDvLocsStart[fieldID] = uint64(w.Count())

		// update the field doc values
		// NOTE: doc values continue to use legacy chunk mode
		chunkSize, err := getChunkSize(LegacyChunkMode, 0, 0)
		if err != nil {
			return nil, err
		}
		if fieldsOptions[fieldName].SkipDVChunking() {
			chunkSize = 1
		}
		fdvEncoder := newChunkedContentCoder(chunkSize, newSegDocCount-1, w, true, fieldsOptions[fieldName].SkipDVCompression())

		fdvReadersAvailable := false
		var dvIterClone *docValueReader
		var dvIter *docValueReader
		// every segment with the field's doc values, not only those with
		// its terms: a field may give doc values and have no terms
		// (DocValueField)
		for segmentI, segment := range segments {
			// check for the closure in meantime
			if isClosed(closeCh) {
				return nil, seg.ErrClosed
			}
			// early exit if docvalues are not wanted for this field
			if !fieldsOptions[fieldName].IncludeDocValues() {
				continue
			}
			fieldIDPlus1 := uint16(segment.fieldsMap[fieldName])
			dvrs := segment.fieldDvReaders[SectionInvertedTextIndex]
			if fieldIDPlus1 == 0 || int(fieldIDPlus1) > len(dvrs) {
				continue
			}
			dvIter = dvrs[fieldIDPlus1-1]
			if dvIter != nil {
				fdvReadersAvailable = true
				dvIterClone = dvIter.cloneInto(dvIterClone)
				docNums := newDocNumsIn[segmentI]
				err = dvIterClone.iterateAllDocValues(segment, func(docNum uint64, terms []byte) error {
					if docNums[docNum] == docDropped {
						return nil
					}
					err := fdvEncoder.Add(docNums[docNum], terms)
					if err != nil {
						return err
					}
					return nil
				})
				if err != nil {
					return nil, err
				}
			}
		}

		if fdvReadersAvailable {
			err = fdvEncoder.Close()
			if err != nil {
				return nil, err
			}

			// persist the doc value details for this field
			_, err = fdvEncoder.Write()
			if err != nil {
				return nil, err
			}

			// get the field doc value offset (end)
			fieldDvLocsEnd[fieldID] = uint64(w.Count())
		} else {
			fieldDvLocsStart[fieldID] = fieldNotUninverted
			fieldDvLocsEnd[fieldID] = fieldNotUninverted
		}

		fieldStart := w.Count()

		n = binary.PutUvarint(bufMaxVarintLen64, fieldDvLocsStart[fieldID])
		_, err = w.Write(bufMaxVarintLen64[:n])
		if err != nil {
			return nil, err
		}

		n = binary.PutUvarint(bufMaxVarintLen64, fieldDvLocsEnd[fieldID])
		_, err = w.Write(bufMaxVarintLen64[:n])
		if err != nil {
			return nil, err
		}

		n = binary.PutUvarint(bufMaxVarintLen64, dictOffsets[fieldID])
		_, err = w.Write(bufMaxVarintLen64[:n])
		if err != nil {
			return nil, err
		}

		fieldAddrs[fieldID] = fieldStart

		// reset vellum buffer and vellum builder
		vellumBuf.Reset()
		err = newVellum.Reset(&vellumBuf)
		if err != nil {
			return nil, err
		}
	}
	return fieldAddrs, nil
}

func (i *invertedTextIndexSection) Merge(opaque map[int]resetable, segments []*SegmentBase,
	drops []*roaring.Bitmap, fieldsInv []string, newDocNumsIn [][]uint64,
	w *FileWriter, closeCh chan struct{}) error {
	io := i.getInvertedIndexOpaque(opaque)
	fieldAddrs, err := mergeAndPersistInvertedSection(segments, drops, fieldsInv,
		io.FieldsMap, io.FieldsOptions, io.fieldsSame, newDocNumsIn, io.numDocs, io.chunkMode, w, closeCh, io.locFmt)
	if err != nil {
		return err
	}

	io.fieldAddrs = fieldAddrs
	return nil
}

func (i *invertedIndexOpaque) grabBuf(size int) []byte {
	buf := i.tmp0
	if cap(buf) < size {
		buf = make([]byte, size)
		i.tmp0 = buf
	}
	return buf[:size]
}

func (i *invertedIndexOpaque) incrementBytesWritten(bytes uint64) {
	i.bytesWritten += bytes
}

func (i *invertedIndexOpaque) BytesWritten() uint64 {
	return i.bytesWritten
}

func (i *invertedIndexOpaque) BytesRead() uint64 {
	return 0
}

func (i *invertedIndexOpaque) ResetBytesRead(uint64) {}

// writeEstimate is about the bytes writeDicts writes: its term
// locations, which are encoded about as packed runs are, a fifth more
// (and unpacked
// ones about 5 bytes each), the freqs and norms, the terms (in the
// dictionaries and doc values), and a little per postings list.
func (io *invertedIndexOpaque) writeEstimate() int {
	n := 0
	if io.locFmt == locsBlock {
		// block-packed runs take what the text makes them: count it
		// a packed run is written as it is, with a group header and
		// its last block's
		for _, runs := range io.Runs {
			for _, r := range runs {
				n += int(r.plen) + 4 + 2*len(io.runAPs[r.ap])
			}
		}
	} else {
		for _, runs := range io.Runs {
			for _, r := range runs {
				n += int(r.plen) + 1
			}
		}
		// a written location's position delta carries one more bit
		// (whether field or array positions follow), which tips some
		// into one more varint byte
		n += n / 5
	}
	for _, locs := range io.Locs {
		n += 5 * len(locs)
	}
	for _, fns := range io.FreqNorms {
		n += 2*len(fns) + 32 // freq and flags; norms are the field lengths
	}
	for fieldID, keys := range io.DictKeys {
		dv := fieldID < len(io.IncludeDocValues) && io.IncludeDocValues[fieldID]
		for _, k := range keys {
			n += 2*len(k) + 8
			if dv {
				// each document's list of its terms (compressed)
				n += 4 * len(io.FreqNorms[io.Dicts[fieldID][k]-1])
			}
		}
	}
	return n
}

func (io *invertedIndexOpaque) writeDicts(w *FileWriter) error {
	if len(io.results) == 0 {
		return nil
	}

	// make room at once for what is about to be written, rather than
	// let the segment's buffer double (and copy itself) as it grows
	w.grow(io.writeEstimate())

	dictOffsets := make([]uint64, len(io.FieldsInv))
	var err error

	fdvOffsetsStart := make([]uint64, len(io.FieldsInv))
	fdvOffsetsEnd := make([]uint64, len(io.FieldsInv))

	buf := io.grabBuf(binary.MaxVarintLen64)

	// these int coders are initialized with chunk size 1024
	// however this will be reset to the correct chunk size
	// while processing each individual field-term section
	tfEncoder := newChunkedIntCoder(1024, uint64(len(io.results)-1))
	locEncoder := newChunkedIntCoder(1024, uint64(len(io.results)-1))
	var locBuf []byte // one (doc, term) run of encoded locations
	var lw locRunWriter

	// each doc's terms, for doc values: the last segment's lists, kept
	docTermMap := io.docTermMap
	defer func() { io.docTermMap = docTermMap }()

	if io.builder == nil {
		io.builder, err = vellum.New(&io.builderBuf, vellumBuilderOpts)
		if err != nil {
			return err
		}
	}

	for fieldID, terms := range io.DictKeys {
		if cap(docTermMap) < len(io.results) {
			docTermMap = append(docTermMap[:cap(docTermMap)], make([][]byte, roomy(len(io.results))-cap(docTermMap))...)
			docTermMap = docTermMap[:len(io.results)]
			for docNum := range docTermMap {
				docTermMap[docNum] = docTermMap[docNum][:0]
			}
		} else {
			docTermMap = docTermMap[:len(io.results)]
			for docNum := range docTermMap { // reset the docTermMap
				docTermMap[docNum] = docTermMap[docNum][:0]
			}
		}

		dict := io.Dicts[fieldID]

		for _, term := range terms { // terms are already sorted
			pid := dict[term] - 1

			postingsBS := io.postingsOf(pid)

			freqNorms := io.FreqNorms[pid]
			freqNormOffset := 0

			locs := io.Locs[pid]
			locOffset := 0
			runs := io.Runs[pid]
			runOffset := 0

			var cardinality uint64
			if postingsBS != nil {
				cardinality = postingsBS.GetCardinality()
			}
			chunkSize, err := getChunkSize(io.chunkMode, cardinality, uint64(len(io.results)))
			if err != nil {
				return err
			}
			tfEncoder.SetChunkSize(chunkSize, uint64(len(io.results)-1))
			locEncoder.SetChunkSize(chunkSize, uint64(len(io.results)-1))

			postingsItr := &io.postingsItr
			postingsItr.Initialize(postingsBS)
			for postingsItr.HasNext() {
				docNum := uint64(postingsItr.Next())

				freqNorm := freqNorms[freqNormOffset]

				// the locations first: whether they are positions only
				// goes with the freq
				posOnly := false
				if freqNorm.numLocs > 0 {
					lw.reset(io.locFmt, locBuf[:0])
					lw.postField = uint64(fieldID)
					docRuns := runs[runOffset : runOffset+int(freqNorm.numRuns)]
					runOffset += int(freqNorm.numRuns)
					numUnpacked := freqNorm.numLocs
					for _, r := range docRuns {
						numUnpacked -= int(r.n)
					}
					for _, loc := range locs[locOffset : locOffset+numUnpacked] {
						lw.add(uint64(loc.fieldID),
							loc.pos(), loc.start(), loc.end(), loc.arrayposs())
					}
					for _, r := range docRuns {
						ap := io.runAPs[r.ap]
						if len(ap) == 0 {
							ap = nil
						}
						if err := lw.addPacked(uint64(r.fieldID), ap, int(r.n), r.bytes()); err != nil {
							return err
						}
					}
					run := lw.finishRun(uint64(freqNorm.freq))
					posOnly = lw.posOnly
					if !posOnly {
						locBuf = run
						err = locEncoder.Add(docNum, uint64(len(run)))
						if err != nil {
							return err
						}
					}
					err = locEncoder.AddBytes(docNum, run)
					if err != nil {
						return err
					}
					locOffset += numUnpacked
				}

				// the norm is not written: it is the document's length of
				// the field, in the field lengths section
				err = tfEncoder.Add(docNum,
					encodeFreqLocs(freqNorm.freq, freqNorm.numLocs > 0, posOnly))
				if err != nil {
					return err
				}

				freqNormOffset++

				if io.IncludeDocValues[fieldID] {
					docTermMap[docNum] = append(
						append(docTermMap[docNum], term...),
						index.DocValueTermSeparator)
				}
			}

			tfEncoder.Close()
			locEncoder.Close()
			io.incrementBytesWritten(locEncoder.getBytesWritten())
			io.incrementBytesWritten(tfEncoder.getBytesWritten())

			postingsOffset, err :=
				writePostings(postingsBS, tfEncoder, locEncoder, nil, w, buf)
			if err != nil {
				return err
			}

			if postingsOffset > uint64(0) {
				err = io.builder.Insert([]byte(term), postingsOffset)
				if err != nil {
					return err
				}
			}

			tfEncoder.Reset()
			locEncoder.Reset()
		}

		err = io.builder.Close()
		if err != nil {
			return err
		}

		// record where this dictionary starts
		dictOffsets[fieldID] = uint64(w.Count())

		vellumData := w.process(io.builderBuf.Bytes())

		// write out the length of the vellum data
		n := binary.PutUvarint(buf, uint64(len(vellumData)))
		_, err = w.Write(buf[:n])
		if err != nil {
			return err
		}

		io.incrementBytesWritten(uint64(len(vellumData)))

		// write this vellum to disk
		_, err = w.Write(vellumData)
		if err != nil {
			return err
		}

		// reset vellum for reuse
		io.builderBuf.Reset()

		err = io.builder.Reset(&io.builderBuf)
		if err != nil {
			return err
		}

		// write the field doc values
		// NOTE: doc values continue to use legacy chunk mode
		chunkSize, err := getChunkSize(LegacyChunkMode, 0, 0)
		if err != nil {
			return err
		}
		if io.FieldsOptions[io.FieldsInv[fieldID]].SkipDVChunking() {
			chunkSize = 1
		}
		fdvEncoder := io.docValueCoder(chunkSize, uint64(len(io.results)-1), w, io.FieldsOptions[io.FieldsInv[fieldID]].SkipDVCompression())
		if io.IncludeDocValues[fieldID] {
			for docNum, docTerms := range docTermMap {
				if fieldTermMap, ok := io.extraDocValues[docNum]; ok {
					if sTerms, ok := fieldTermMap[uint16(fieldID)]; ok {
						for _, sTerm := range sTerms {
							docTerms = append(append(docTerms, sTerm...), index.DocValueTermSeparator)
						}
					}
				}
				if len(docTerms) > 0 {
					err = fdvEncoder.Add(uint64(docNum), docTerms)
					if err != nil {
						return err
					}
				}
			}
			err = fdvEncoder.Close()
			if err != nil {
				return err
			}

			io.incrementBytesWritten(fdvEncoder.getBytesWritten())

			fdvOffsetsStart[fieldID] = uint64(w.Count())

			_, err = fdvEncoder.Write()
			if err != nil {
				return err
			}

			fdvOffsetsEnd[fieldID] = uint64(w.Count())
			fdvEncoder.Reset()
		} else {
			fdvOffsetsStart[fieldID] = fieldNotUninverted
			fdvOffsetsEnd[fieldID] = fieldNotUninverted
		}

		fieldStart := w.Count()

		n = binary.PutUvarint(buf, fdvOffsetsStart[fieldID])
		_, err = w.Write(buf[:n])
		if err != nil {
			return err
		}

		n = binary.PutUvarint(buf, fdvOffsetsEnd[fieldID])
		_, err = w.Write(buf[:n])
		if err != nil {
			return err
		}

		n = binary.PutUvarint(buf, dictOffsets[fieldID])
		_, err = w.Write(buf[:n])
		if err != nil {
			return err
		}

		io.fieldAddrs[fieldID] = fieldStart
	}

	return nil
}

func (io *invertedIndexOpaque) process(field index.Field, fieldID uint16, docNum uint32) {
	if !io.init && io.results != nil {
		io.realloc()
		io.init = true
	}

	// if the fieldID is MaxUint16, it's mainly indicated that the caller has
	// finished invoking the process() for every field on that doc.
	if fieldID == math.MaxUint16 {
		for fid, tfs := range io.reusableFieldTFs {
			dict := io.Dicts[fid]
			norm := math.Float32frombits(uint32(io.reusableFieldLens[fid]))

			var packed []packedLocsField
			if fid < len(io.reusableFieldPacked) {
				packed = io.reusableFieldPacked[fid]
			}
			var (
				pid     uint64
				numLocs int
				numRuns int32
			)
			visit := func(field string, ap []uint64, n int, b []byte) {
				locf := uint16(fid)
				if field != "" {
					locf = uint16(io.getOrDefineField(field))
				}
				io.Runs[pid] = append(io.Runs[pid], io.newRun(b, ap, n, locf))
				numLocs += n
				numRuns++
			}
			for term, tf := range tfs {
				pid = dict[term] - 1
				io.addPosting(pid, docNum)

				numLocs, numRuns = len(tf.Locations), 0
				for _, pf := range packed {
					pf.VisitPackedLocations(term, visit)
				}

				io.FreqNorms[pid] = append(io.FreqNorms[pid],
					interimFreqNorm{
						freq:    uint64(tf.Frequency()),
						norm:    norm,
						numRuns: numRuns,
						numLocs: numLocs,
					})
				io.lastDoc[pid] = docNum + 1

				if len(tf.Locations) > 0 {
					locs := io.Locs[pid]

					for _, loc := range tf.Locations {
						var locf = uint16(fid)
						if loc.Field != "" {
							locf = uint16(io.getOrDefineField(loc.Field))
						}
						locs = append(locs, interimLoc{loc: loc, fieldID: locf})
					}

					io.Locs[pid] = locs
				}
			}
		}
		for fid, pts := range io.reusablePackedTerms {
			if len(pts) == 0 {
				continue
			}
			dict := io.Dicts[fid]
			norm := math.Float32frombits(uint32(io.reusableFieldLens[fid]))
			for _, pt := range pts {
				pt.VisitPackedTerms(func(term []byte, freq int, field string, ap []uint64, n int, b []byte) {
					pid := dict[string(term)] - 1
					locf := uint16(fid)
					if field != "" {
						locf = uint16(io.getOrDefineField(field))
					}
					if io.lastDoc[pid] == docNum+1 {
						// the doc's other field of this id had the term
						fn := &io.FreqNorms[pid][len(io.FreqNorms[pid])-1]
						fn.freq += uint64(freq)
						fn.numLocs += n
						if n > 0 {
							fn.numRuns++
						}
					} else {
						io.addPosting(pid, docNum)
						var runs int32
						if n > 0 {
							runs = 1
						}
						io.FreqNorms[pid] = append(io.FreqNorms[pid],
							interimFreqNorm{freq: uint64(freq), norm: norm, numRuns: runs, numLocs: n})
						io.lastDoc[pid] = docNum + 1
					}
					if n > 0 {
						io.Runs[pid] = append(io.Runs[pid], io.newRun(b, ap, n, locf))
					}
				})
			}
			clear(pts)
			io.reusablePackedTerms[fid] = pts[:0]
		}
		for i := 0; i < len(io.FieldsInv); i++ { // clear these for reuse
			io.reusableFieldLens[i] = 0
			io.reusableFieldTFs[i] = nil
		}
		for i := range io.reusableFieldPacked {
			clear(io.reusableFieldPacked[i])
			io.reusableFieldPacked[i] = io.reusableFieldPacked[i][:0]
		}
		return
	}

	if pt, ok := asPackedTerms(field); ok {
		for int(fieldID) >= len(io.reusablePackedTerms) {
			io.reusablePackedTerms = append(io.reusablePackedTerms, nil)
		}
		io.reusablePackedTerms[fieldID] = append(io.reusablePackedTerms[fieldID], pt)
		io.reusableFieldLens[fieldID] += field.AnalyzedLength()
		return
	}
	if pf, ok := field.(packedLocsField); ok && pf.HasPackedLocations() {
		for int(fieldID) >= len(io.reusableFieldPacked) {
			io.reusableFieldPacked = append(io.reusableFieldPacked, nil)
		}
		io.reusableFieldPacked[fieldID] = append(io.reusableFieldPacked[fieldID], pf)
	}
	io.reusableFieldLens[fieldID] += field.AnalyzedLength()
	existingFreqs := io.reusableFieldTFs[fieldID]
	if existingFreqs != nil {
		existingFreqs.MergeAll(field.Name(), field.AnalyzedTokenFrequencies())
	} else {
		io.reusableFieldTFs[fieldID] = field.AnalyzedTokenFrequencies()
	}
}

func (i *invertedIndexOpaque) initDictsAndKeysFromFields(hints []int) {
	numFields := len(i.FieldsInv)

	// Resize or allocate Dicts
	if cap(i.Dicts) >= numFields {
		i.Dicts = i.Dicts[:numFields]
	} else {
		i.Dicts = make([]map[string]uint64, numFields)
	}

	// Resize or allocate DictKeys
	if cap(i.DictKeys) >= numFields {
		i.DictKeys = i.DictKeys[:numFields]
	} else {
		i.DictKeys = make([][]string, numFields)
	}

	for idx := 0; idx < numFields; idx++ {
		h := 0
		if idx < len(hints) {
			h = hints[idx]
		}
		// --- Dicts ---
		if i.Dicts[idx] == nil || h > 1024 {
			i.Dicts[idx] = make(map[string]uint64, h)
		} else {
			clear(i.Dicts[idx])
		}

		// --- DictKeys ---
		if cap(i.DictKeys[idx]) < h {
			i.DictKeys[idx] = make([]string, 0, h)
		} else if i.DictKeys[idx] != nil {
			i.DictKeys[idx] = i.DictKeys[idx][:0]
		}
	}
}

func (i *invertedIndexOpaque) realloc() {
	var pidNext int

	var totTFs int
	var totLocs int

	// a lower bound of each field's distinct terms: the most any one doc
	// has (all of them, for a segment of one doc), to size the term
	// dictionaries for at once rather than grow them
	var hints []int
	hint := func(field index.Field) {
		fieldID := i.getOrDefineField(field.Name())
		for len(hints) <= fieldID {
			hints = append(hints, 0)
		}
		n := 0
		if pt, ok := asPackedTerms(field); ok {
			n = pt.PackedTermCount()
		} else {
			n = len(field.AnalyzedTokenFrequencies())
		}
		hints[fieldID] = max(hints[fieldID], n)
	}
	for _, result := range i.results {
		result.VisitComposite(func(field index.CompositeField) { hint(field) })
		result.VisitFields(func(field index.Field) { hint(field) })
	}

	// initialize dicts and dict keys from fieldsMap
	i.initDictsAndKeysFromFields(hints)
	sum := 0
	for _, h := range hints {
		sum += h
	}
	if cap(i.numTermsPerPostingsList) < sum {
		i.numTermsPerPostingsList = make([]int, 0, roomy(sum))
		i.numLocsPerPostingsList = make([]int, 0, roomy(sum))
	}

	visitField := func(field index.Field, docNum int) {
		fieldID := uint16(i.getOrDefineField(field.Name()))

		dict := i.Dicts[fieldID]
		dictKeys := i.DictKeys[fieldID]

		if pt, ok := asPackedTerms(field); ok {
			pt.VisitPackedTerms(func(term []byte, _ int, _ string, _ []uint64, _ int, _ []byte) {
				if _, exists := dict[string(term)]; !exists {
					pidNext++
					k := string(term)
					dict[k] = uint64(pidNext)
					dictKeys = append(dictKeys, k)
					i.numTermsPerPostingsList = append(i.numTermsPerPostingsList, 0)
					i.numLocsPerPostingsList = append(i.numLocsPerPostingsList, 0)
				}
				i.numTermsPerPostingsList[dict[string(term)]-1]++
			})
			totTFs += pt.PackedTermCount()
			i.DictKeys[fieldID] = dictKeys
			if field.Options().IncludeDocValues() {
				i.IncludeDocValues[fieldID] = true
			}
			return
		}

		tfs := field.AnalyzedTokenFrequencies()
		for term, tf := range tfs {
			pidPlus1, exists := dict[term]
			if !exists {
				pidNext++
				pidPlus1 = uint64(pidNext)

				dict[term] = pidPlus1
				dictKeys = append(dictKeys, term)

				i.numTermsPerPostingsList = append(i.numTermsPerPostingsList, 0)
				i.numLocsPerPostingsList = append(i.numLocsPerPostingsList, 0)
			}

			pid := pidPlus1 - 1

			i.numTermsPerPostingsList[pid] += 1
			i.numLocsPerPostingsList[pid] += len(tf.Locations)

			totLocs += len(tf.Locations)
		}

		totTFs += len(tfs)

		i.DictKeys[fieldID] = dictKeys
		if field.Options().IncludeDocValues() {
			i.IncludeDocValues[fieldID] = true
		}

		var extra []byte
		switch f := field.(type) {
		case index.GeoShapeField:
			extra = f.EncodedShape()
		case DocValueField:
			extra = f.DocValue()
		}
		if extra != nil {
			if _, exists := i.extraDocValues[docNum]; !exists {
				i.extraDocValues[docNum] = make(map[uint16][][]byte)
			}
			i.extraDocValues[docNum][fieldID] = append(i.extraDocValues[docNum][fieldID], extra)
		}
	}

	if cap(i.IncludeDocValues) >= len(i.FieldsInv) {
		i.IncludeDocValues = i.IncludeDocValues[:len(i.FieldsInv)]
	} else {
		i.IncludeDocValues = make([]bool, len(i.FieldsInv))
	}

	if i.extraDocValues == nil {
		i.extraDocValues = map[int]map[uint16][][]byte{}
	}

	for docNum, result := range i.results {
		// walk each composite field
		result.VisitComposite(func(field index.CompositeField) {
			visitField(field, docNum)
		})

		// walk each field
		result.VisitFields(func(field index.Field) {
			visitField(field, docNum)
		})
	}

	numPostingsLists := pidNext

	// bitmaps are made when a term has a second doc (process)
	if cap(i.Postings) >= numPostingsLists {
		i.Postings = i.Postings[:numPostingsLists]
	} else {
		postings := make([]*roaring.Bitmap, numPostingsLists, roomy(numPostingsLists))
		copy(postings, i.Postings[:cap(i.Postings)])
		i.Postings = postings
	}
	if cap(i.firstDoc) >= numPostingsLists {
		i.firstDoc = i.firstDoc[:numPostingsLists]
		clear(i.firstDoc)
	} else {
		i.firstDoc = make([]uint32, numPostingsLists, roomy(numPostingsLists))
	}
	if cap(i.lastDoc) >= numPostingsLists {
		i.lastDoc = i.lastDoc[:numPostingsLists]
		clear(i.lastDoc)
	} else {
		i.lastDoc = make([]uint32, numPostingsLists, roomy(numPostingsLists))
	}

	if cap(i.FreqNorms) >= numPostingsLists {
		i.FreqNorms = i.FreqNorms[:numPostingsLists]
	} else {
		i.FreqNorms = make([][]interimFreqNorm, numPostingsLists, roomy(numPostingsLists))
	}

	if cap(i.freqNormsBacking) >= totTFs {
		i.freqNormsBacking = i.freqNormsBacking[:totTFs]
	} else {
		i.freqNormsBacking = make([]interimFreqNorm, totTFs, roomy(totTFs))
	}

	freqNormsBacking := i.freqNormsBacking
	for pid, numTerms := range i.numTermsPerPostingsList {
		i.FreqNorms[pid] = freqNormsBacking[0:0]
		freqNormsBacking = freqNormsBacking[numTerms:]
	}

	if cap(i.Locs) >= numPostingsLists {
		i.Locs = i.Locs[:numPostingsLists]
	} else {
		i.Locs = make([][]interimLoc, numPostingsLists, roomy(numPostingsLists))
	}

	if cap(i.Runs) >= numPostingsLists {
		i.Runs = i.Runs[:numPostingsLists]
	} else {
		i.Runs = make([][]interimRun, numPostingsLists, roomy(numPostingsLists))
	}
	// a term's runs in a doc: at most one a field with the term, from
	// one backing (a run is 24 bytes; one a posting in small docs);
	// each term's capped, so a term with more (a composite gathering
	// several packed fields) grows apart
	if cap(i.runsBacking) >= totTFs {
		i.runsBacking = i.runsBacking[:totTFs]
	} else {
		i.runsBacking = make([]interimRun, totTFs, roomy(totTFs))
	}
	runsBacking := i.runsBacking
	for pid, numTerms := range i.numTermsPerPostingsList {
		i.Runs[pid] = runsBacking[0:0:numTerms]
		runsBacking = runsBacking[numTerms:]
	}
	if len(i.runAPs) == 0 {
		i.runAPs = append(i.runAPs, nil)
	}

	if cap(i.locsBacking) >= totLocs {
		i.locsBacking = i.locsBacking[:totLocs]
	} else {
		i.locsBacking = make([]interimLoc, totLocs, roomy(totLocs))
	}

	locsBacking := i.locsBacking
	for pid, numLocs := range i.numLocsPerPostingsList {
		i.Locs[pid] = locsBacking[0:0]
		locsBacking = locsBacking[numLocs:]
	}

	for _, dict := range i.DictKeys {
		sort.Strings(dict)
	}

	if cap(i.reusableFieldTFs) >= len(i.FieldsInv) {
		i.reusableFieldTFs = i.reusableFieldTFs[:len(i.FieldsInv)]
	} else {
		i.reusableFieldTFs = make([]index.TokenFrequencies, len(i.FieldsInv))
	}

	if cap(i.reusableFieldLens) >= len(i.FieldsInv) {
		i.reusableFieldLens = i.reusableFieldLens[:len(i.FieldsInv)]
	} else {
		i.reusableFieldLens = make([]int, len(i.FieldsInv))
	}
}

func (i *invertedTextIndexSection) getInvertedIndexOpaque(opaque map[int]resetable) *invertedIndexOpaque {
	if _, ok := opaque[SectionInvertedTextIndex]; !ok {
		opaque[SectionInvertedTextIndex] = i.InitOpaque(nil)
	}
	return opaque[SectionInvertedTextIndex].(*invertedIndexOpaque)
}

func (i *invertedIndexOpaque) getOrDefineField(fieldName string) int {
	fieldIDPlus1, exists := i.FieldsMap[fieldName]
	if !exists {
		fieldIDPlus1 = uint16(len(i.FieldsInv) + 1)
		i.FieldsMap[fieldName] = fieldIDPlus1
		i.FieldsInv = append(i.FieldsInv, fieldName)

		i.Dicts = append(i.Dicts, make(map[string]uint64))

		n := len(i.DictKeys)
		if n < cap(i.DictKeys) {
			i.DictKeys = i.DictKeys[:n+1]
			i.DictKeys[n] = i.DictKeys[n][:0]
		} else {
			i.DictKeys = append(i.DictKeys, []string(nil))
		}
	}

	return int(fieldIDPlus1 - 1)
}

func (i *invertedTextIndexSection) InitOpaque(args map[string]interface{}) resetable {
	rv := &invertedIndexOpaque{
		fieldAddrs: map[int]int{},
	}
	for k, v := range args {
		rv.Set(k, v)
	}

	return rv
}

type invertedIndexOpaque struct {
	docTermMap   [][]byte             // writeDicts', kept
	dvCoder      *chunkedContentCoder // docValueCoder's
	bytesWritten uint64               // atomic access to this variable, moved to top to correct alignment issues on ARM, 386 and 32-bit MIPS.

	results []index.Document

	chunkMode uint32

	// locFmt: how term locations are written
	locFmt locFormat

	// indicates whethere the following structs are initialized
	init bool

	// FieldsMap adds 1 to field id to avoid zero value issues
	//  name -> field id + 1
	FieldsMap map[string]uint16

	// FieldsInv is the inverse of FieldsMap
	//  field id -> name
	FieldsInv []string

	// Field indexing options
	//  field name -> options
	FieldsOptions map[string]index.FieldIndexingOptions

	// Term dictionaries for each field
	//  field id -> term -> postings list id + 1
	Dicts []map[string]uint64

	// Terms for each field, where terms are sorted ascending
	//  field id -> []term
	DictKeys [][]string

	// Fields whose IncludeDocValues is true
	//  field id -> bool
	IncludeDocValues []bool

	// postings id -> bitmap of docNums; nil while the term has one doc,
	// which firstDoc holds
	Postings []*roaring.Bitmap
	// postings id -> its first docNum + 1, while it has no bitmap
	firstDoc []uint32
	// scratchBS: the bitmap a term of one doc is written from
	scratchBS *roaring.Bitmap

	// postings id -> freq/norm's, one for each docNum in postings
	FreqNorms        [][]interimFreqNorm
	freqNormsBacking []interimFreqNorm

	// postings id -> locs, one for each freq
	Locs        [][]interimLoc
	locsBacking []interimLoc

	// postings id -> runs of packed locs, numRuns for each freq
	Runs        [][]interimRun
	runsBacking []interimRun
	// the array positions of runs: runAPs[0] is none
	runAPs [][]uint64

	numTermsPerPostingsList []int // key is postings list id
	numLocsPerPostingsList  []int // key is postings list id

	// store terms that are unnecessary for the term dictionaries but needed in doc values
	// eg - encoded geoshapes
	// docNum -> fieldID -> terms
	extraDocValues map[int]map[uint16][][]byte

	builder    *vellum.Builder
	builderBuf bytes.Buffer

	// reusable stuff for processing fields etc.
	reusableFieldLens []int
	reusableFieldTFs  []index.TokenFrequencies
	// field id -> the doc's fields of that id whose locations are packed
	reusableFieldPacked [][]packedLocsField
	// field id -> the doc's fields of that id whose terms are packed
	// (packedTermsField), read in order rather than as TokenFreqs
	reusablePackedTerms [][]packedTermsField
	// lastDoc[pid]: 1 + the doc that last got a posting of pid, so a
	// doc's second field with a term adds to its posting
	lastDoc []uint32

	tmp0 []byte

	postingsItr roaring.IntIterator

	fieldAddrs map[int]int

	fieldsSame bool
	numDocs    uint64
}

func (io *invertedIndexOpaque) Reset() (err error) {
	// cleanup stuff over here
	io.results = nil
	io.init = false
	io.locFmt = locsPlain
	io.chunkMode = 0
	io.FieldsMap = nil
	io.FieldsOptions = nil
	io.FieldsInv = nil
	for i := range io.Dicts {
		io.Dicts[i] = nil
	}
	io.Dicts = io.Dicts[:0]
	for i := range io.DictKeys {
		io.DictKeys[i] = io.DictKeys[i][:0]
	}
	io.DictKeys = io.DictKeys[:0]
	for i := range io.IncludeDocValues {
		io.IncludeDocValues[i] = false
	}
	io.IncludeDocValues = io.IncludeDocValues[:0]
	for _, idn := range io.Postings {
		if idn != nil {
			idn.Clear()
		}
	}
	io.Postings = io.Postings[:0]
	io.firstDoc = io.firstDoc[:0]
	io.FreqNorms = io.FreqNorms[:0]
	for i := range io.freqNormsBacking {
		io.freqNormsBacking[i] = interimFreqNorm{}
	}
	io.freqNormsBacking = io.freqNormsBacking[:0]
	io.Locs = io.Locs[:0]
	for i := range io.Runs {
		io.Runs[i] = nil
	}
	io.Runs = io.Runs[:0]
	clear(io.runsBacking)
	io.runsBacking = io.runsBacking[:0]
	clear(io.runAPs)
	io.runAPs = io.runAPs[:0]
	for i := range io.locsBacking {
		io.locsBacking[i] = interimLoc{}
	}
	io.locsBacking = io.locsBacking[:0]
	io.numTermsPerPostingsList = io.numTermsPerPostingsList[:0]
	io.numLocsPerPostingsList = io.numLocsPerPostingsList[:0]
	io.builderBuf.Reset()
	if io.builder != nil {
		err = io.builder.Reset(&io.builderBuf)
	}

	io.reusableFieldLens = io.reusableFieldLens[:0]
	io.reusableFieldTFs = io.reusableFieldTFs[:0]
	for i := range io.reusablePackedTerms {
		clear(io.reusablePackedTerms[i])
		io.reusablePackedTerms[i] = io.reusablePackedTerms[i][:0]
	}
	io.lastDoc = io.lastDoc[:0]

	io.tmp0 = io.tmp0[:0]
	io.extraDocValues = nil
	atomic.StoreUint64(&io.bytesWritten, 0)
	io.fieldsSame = false
	io.numDocs = 0

	clear(io.fieldAddrs)

	return err
}
func (i *invertedIndexOpaque) Set(key string, val interface{}) {
	switch key {
	case "results":
		i.results = val.([]index.Document)
	case "chunkMode":
		i.chunkMode = val.(uint32)
	case "fieldsSame":
		i.fieldsSame = val.(bool)
	case "fieldsMap":
		i.FieldsMap = val.(map[string]uint16)
	case "fieldsOptions":
		i.FieldsOptions = val.(map[string]index.FieldIndexingOptions)
	case "fieldsInv":
		i.FieldsInv = val.([]string)
	case "numDocs":
		i.numDocs = val.(uint64)
	case "locFmt":
		i.locFmt = val.(locFormat)
	}
}

// newRun is a run of n locations packed in b, at array positions ap
// (kept once in runAPs while the same as the last run's).
func (io *invertedIndexOpaque) newRun(b []byte, ap []uint64, n int, fieldID uint16) interimRun {
	r := interimRun{packed: unsafe.SliceData(b), plen: uint32(len(b)), n: uint32(n), fieldID: fieldID}
	if len(ap) > 0 {
		k := len(io.runAPs) - 1
		if last := io.runAPs[k]; len(last) != len(ap) || unsafe.SliceData(last) != unsafe.SliceData(ap) {
			io.runAPs = append(io.runAPs, ap)
			k++
		}
		r.ap = uint32(k)
	}
	return r
}

// addPosting adds docNum to the postings of pid: as its first doc, or to
// its bitmap, made when it has a second.
func (io *invertedIndexOpaque) addPosting(pid uint64, docNum uint32) {
	if bs := io.Postings[pid]; bs != nil {
		bs.Add(docNum)
		return
	}
	switch f := io.firstDoc[pid]; f {
	case 0:
		io.firstDoc[pid] = docNum + 1
	case docNum + 1:
	default:
		bs := roaring.New()
		bs.Add(f - 1)
		bs.Add(docNum)
		io.Postings[pid] = bs
	}
}

// postingsOf is the bitmap of pid's docs: its own, or, while it has one
// doc, scratchBS holding it (until the next call).
func (io *invertedIndexOpaque) postingsOf(pid uint64) *roaring.Bitmap {
	if bs := io.Postings[pid]; bs != nil {
		return bs
	}
	if io.scratchBS == nil {
		io.scratchBS = roaring.New()
	}
	io.scratchBS.Clear()
	if f := io.firstDoc[pid]; f != 0 {
		io.scratchBS.Add(f - 1)
	}
	return io.scratchBS
}

// roomy is the capacity to give working state that has to grow for n:
// room for the next segment's being a little larger, as successive
// segments of a shard's indexing often are, so it is not remade.
func roomy(n int) int {
	return n + n/4
}

// docValueCoder is the coder of a field's doc values, one kept from
// field to field and segment to segment, its buffers with it.
func (io *invertedIndexOpaque) docValueCoder(chunkSize, maxDocNum uint64, w *FileWriter, skipCompression bool) *chunkedContentCoder {
	c := io.dvCoder
	if c == nil {
		c = newChunkedContentCoder(chunkSize, maxDocNum, w, false, skipCompression)
		io.dvCoder = c
		return c
	}
	// sized first, so Reset clears every chunk length now in use
	c.SetChunkSize(chunkSize, maxDocNum)
	c.Reset()
	c.w, c.progressiveWrite, c.skipCompression = w, false, skipCompression
	return c
}
