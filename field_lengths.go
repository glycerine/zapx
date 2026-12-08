package zap

// FieldLengths returns field's length (analyzed tokens) in each of the
// segment's documents (0: none), how many have the field, and their
// total length; ok false if the segment does not hold them.
func (sb *SegmentBase) FieldLengths(field string) (lens []uint32, docs, total uint64, ok bool) {
	return nil, 0, 0, false
}
