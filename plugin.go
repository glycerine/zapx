//  Copyright (c) 2020 Couchbase, Inc.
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

// ZapPlugin implements the Plugin interface of
// the blevesearch/scorch_segment_api pkg
type ZapPlugin struct {
	locFmt locFormat // the format of the segments it writes
}

// NewDeltaLocsPlugin is a ZapPlugin writing segments of VersionDeltaLocs,
// with term locations delta-encoded; it opens segments of Version too.
func NewDeltaLocsPlugin() *ZapPlugin { return &ZapPlugin{locFmt: locsDelta} }

// NewBlockLocsPlugin is a ZapPlugin writing segments of VersionBlockLocs,
// with each run of term locations block-packed; it opens segments of
// Version and VersionDeltaLocs too.
func NewBlockLocsPlugin() *ZapPlugin { return &ZapPlugin{locFmt: locsBlock} }

// withFormat is config (copied) saying which format z writes.
func (z *ZapPlugin) withFormat(config map[string]interface{}) map[string]interface{} {
	rv := make(map[string]interface{}, len(config)+1)
	for k, v := range config {
		rv[k] = v
	}
	rv[locFormatConfigKey] = z.locFmt
	return rv
}

// PackedLocations reports that segments built by z read packed term
// locations: a field may give them (see packedLocsField) instead of
// TokenLocations, which then saves most of the memory of a large field's
// analysis.
func (*ZapPlugin) PackedLocations() bool { return true }

func (*ZapPlugin) Type() string {
	return Type
}

func (z *ZapPlugin) Version() uint32 {
	return versionOf(z.locFmt)
}
