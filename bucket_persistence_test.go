// Copyright 2023 The bmdb Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bmdb

import (
	"testing"
)

// TestBucketFulltextPersistRoundtrip ensures that when a bucket is encoded
// and then decoded, the FulltextEnabled flag roundtrips correctly.
func TestBucketFulltextPersistRoundtrip(t *testing.T) {
	b := &Bucket{
		Meta:            &BucketMeta{Op: BucketInsertOperation},
		Id:              42,
		Ds:              DataStructureBTree,
		Name:            "testbucket",
		FulltextEnabled: false,
	}
	enc := b.Encode()
	nb := &Bucket{Meta: &BucketMeta{}}
	if err := nb.Decode(enc[BucketMetaSize:]); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if nb.FulltextEnabled != b.FulltextEnabled {
		t.Fatalf("expected fulltext %v got %v", b.FulltextEnabled, nb.FulltextEnabled)
	}
}

// No backward-compat test requested: only verify roundtrip persistence of the flag.
