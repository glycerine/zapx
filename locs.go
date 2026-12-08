//  Copyright (c) 2017 Couchbase, Inc.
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
	"encoding/binary"
	"math"
)

// VersionDeltaLocs is the segment format of NewDeltaLocsPlugin: Version's
// format, except that term locations are delta-encoded (appendLoc). Its
// number stays clear of upstream zap versions.
const VersionDeltaLocs uint32 = 1017

// deltaLocsConfigKey, set true in a segment config, selects
// VersionDeltaLocs for the segments written with it.
const deltaLocsConfigKey = "zapx_delta_locs"

func deltaLocsConfig(config map[string]interface{}) bool {
	v, _ := config[deltaLocsConfigKey].(bool)
	return v
}

func versionFor(deltaLocs bool) uint32 {
	if deltaLocs {
		return VersionDeltaLocs
	}
	return Version
}

// locState carries the previous location of one (document, term) run of
// locations, which delta-encoded locations are relative to.
type locState struct {
	field, pos, start uint64
}

func newLocState() locState { return locState{field: math.MaxUint64} }

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

// appendLoc encodes one location onto buf.
//
// Version: field, pos, start, end, len(ap), ap... as uvarints.
//
// VersionDeltaLocs: zigzag(pos - prev pos)<<1 | ext, zigzag(start - prev
// start), zigzag(end - start); then, if ext is set, field, len(ap),
// ap.... ext is set when the field differs from the previous location's
// (always, for a run's first location) or there are array positions.
func appendLoc(buf []byte, st *locState, delta bool, field, pos, start, end uint64, ap []uint64) []byte {
	if !delta {
		buf = binary.AppendUvarint(buf, field)
		buf = binary.AppendUvarint(buf, pos)
		buf = binary.AppendUvarint(buf, start)
		buf = binary.AppendUvarint(buf, end)
		buf = binary.AppendUvarint(buf, uint64(len(ap)))
		for _, a := range ap {
			buf = binary.AppendUvarint(buf, a)
		}
		return buf
	}
	var ext uint64
	if field != st.field || len(ap) > 0 {
		ext = 1
	}
	buf = binary.AppendUvarint(buf, zigzag(int64(pos)-int64(st.pos))<<1|ext)
	buf = binary.AppendUvarint(buf, zigzag(int64(start)-int64(st.start)))
	buf = binary.AppendUvarint(buf, zigzag(int64(end)-int64(start)))
	if ext == 1 {
		buf = binary.AppendUvarint(buf, field)
		buf = binary.AppendUvarint(buf, uint64(len(ap)))
		for _, a := range ap {
			buf = binary.AppendUvarint(buf, a)
		}
	}
	st.field, st.pos, st.start = field, pos, start
	return buf
}
