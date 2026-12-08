package zap

// DocValueField is a field that gives its doc value itself: a
// document's doc value of the field is what DocValue returns (with the
// field's terms', if it has any; and it may have none). Its options
// must include index.DocValues. The value must not hold
// index.DocValueTermSeparator (0xff), which ends it.
//
// A value per document (a document's numbers, say, for aggregations)
// is kept this way without a term per document in the dictionary.
type DocValueField interface {
	DocValue() []byte
}
