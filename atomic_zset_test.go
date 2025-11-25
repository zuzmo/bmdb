package bmdb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAtomicZSet_SnapshotEquality verifies that building an AtomicZSet from
// a populated SortedSet produces a snapshot containing all members and that
// PerKeyAtomicZSet read helpers return the expected records.
func TestAtomicZSet_SnapshotEquality(t *testing.T) {
	runBMDBTest(t, nil, func(t *testing.T, db *DB) {
		bucket := "bucket"
		key := GetTestBytes(0)

		txCreateBucket(t, db, DataStructureSortedSet, bucket, nil)

		// insert 10 members
		for i := 0; i < 10; i++ {
			txZAdd(t, db, bucket, key, GetTestBytes(i), float64(i), nil, nil)
		}

		b, err := db.bm.GetBucket(DataStructureSortedSet, bucket)
		require.NoError(t, err)

		// obtain atomic snapshot for this bucket
		az := db.Index.getAtomicZSet(b.Id, db)
		require.NotNil(t, az)

		// read by rank and verify 10 members
		records, scores, err := az.ZRangeByRank(string(key), 1, 10)
		require.NoError(t, err)
		require.Len(t, records, 10)

		for i, rec := range records {
			v, gerr := db.getValueByRecord(rec)
			require.NoError(t, gerr)
			require.Equal(t, GetTestBytes(i), v)
			require.Equal(t, float64(i), scores[i])
		}
	})
}
