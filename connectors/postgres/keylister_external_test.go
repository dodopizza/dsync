//go:build external

package postgres

import (
	"testing"

	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/adiom-data/dsync/protocol/iface"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestKeyListerScansACompositeKeyDocumentTableInIDOrderAndPages(t *testing.T) {
	ctx := testContext(t)
	f := newDocFixture(ctx, t)
	f.exec(ctx, t, `CREATE TABLE %s.items (id text NOT NULL, tenant text NOT NULL, doc jsonb NOT NULL, PRIMARY KEY (id, tenant))`, f.schema)
	f.exec(ctx, t, `INSERT INTO %s.items VALUES ('s:b', 'x', '{"_id": "b", "tenant": "x"}'), ('s:a', 'y', '{"_id": "a", "tenant": "y"}'), ('s:a', 'x', '{"_id": "a", "tenant": "x"}')`, f.schema)
	lister := newKeyLister(f.pool, map[string]string{"db.col": f.schema + ".items"})
	var tuples [][]bson.RawValue
	pages := 0

	err := lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, []string{"tenant"}, 2, func(page [][]bson.RawValue) error {
		pages++
		tuples = append(tuples, page...)
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, 2, pages)
	require.Len(t, tuples, 3)
	require.Equal(t, bson.TypeString, tuples[0][0].Type)
	require.Equal(t, "a", tuples[0][0].StringValue())
	require.Equal(t, "b", tuples[2][0].StringValue())
	require.Equal(t, "x", tuples[2][1].StringValue())
}

func TestNativeWitnessChecksSourceSpellingAndReturnsTheOriginalKey(t *testing.T) {
	ctx := testContext(t)
	f := newDocFixture(ctx, t)
	table := f.schema + ".items"
	f.exec(ctx, t, `CREATE TABLE %s.items (_id uuid UNIQUE NOT NULL, tenant text COLLATE "C" NOT NULL, PRIMARY KEY (tenant, _id))`, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items._id IS 'dsync-key:uuid-n-string'`, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items.tenant IS 'dsync-key:string'`, f.schema)
	sink, err := NewConn(ctx, PostgresSettings{URL: testDSN(t), SlotName: "native_keys"})
	require.NoError(t, err)
	t.Cleanup(sink.Teardown)
	const id = "abcd1234567812341234567890abcdef"
	for _, invalid := range []any{"ABCD1234567812341234567890ABCDEF", "abcd1234-5678-1234-1234-567890abcdef", bson.Binary{Subtype: 4, Data: make([]byte, 16)}} {
		require.Error(t, writeDocs(ctx, sink, table, doc(t, bson.M{"_id": invalid, "tenant": "west"})))
	}
	require.Error(t, writeDocs(ctx, sink, table, doc(t, bson.M{"_id": id, "tenant": 42})))
	require.NoError(t, writeDocs(ctx, sink, table, doc(t, bson.M{"_id": id, "tenant": "West"})))
	meta, err := sink.sinkTable(table)
	require.NoError(t, err)
	idKey, tenant := idPart(t, "_id", id), idPart(t, "tenant", "West")
	for _, update := range []*adiomv1.Update{
		deleteUpdate(idKey), deleteUpdate(idKey, tenant, tenant),
		deleteUpdate(idPart(t, "_id", "ABCD1234567812341234567890ABCDEF"), tenant),
		upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_UPDATE, []*adiomv1.BsonValue{idKey, tenant}, doc(t, bson.M{"_id": id, "tenant": "west"})),
	} {
		_, err := planPostgresUpdates(NewBSONRegistry(), meta, true, false, []*adiomv1.Update{update})
		require.Error(t, err)
	}
	lister := newKeyLister(f.pool, map[string]string{"db.col": table})
	require.Error(t, lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, nil, 10, func([][]bson.RawValue) error { return nil }))
	var got [][]bson.RawValue
	err = lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, []string{"tenant"}, 10, func(page [][]bson.RawValue) error {
		got = append(got, page...)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, [][]bson.RawValue{{rawValue(t, id), rawValue(t, "West")}}, got)
}

func TestSinkMetadataDoesNotRequireUsageOnUnrelatedSchemas(t *testing.T) {
	ctx := testContext(t)
	destination := newDocFixture(ctx, t)
	unrelated := newDocFixture(ctx, t)
	unrelated.exec(ctx, t, `CREATE TABLE %s.items (_id text PRIMARY KEY)`, unrelated.schema)
	destination.exec(ctx, t, `CREATE TABLE %[1]s.items (_id uuid PRIMARY KEY); COMMENT ON COLUMN %[1]s.items._id IS 'dsync-key:uuid-n-string'`, destination.schema)
	metadata, err := getSinkTableMetadata(ctx, destination.pool, nil)
	require.NoError(t, err)
	require.Equal(t, "dsync-key:uuid-n-string", metadata[destination.schema+".items"].Columns[0].ColumnComment)
}

func TestDeclaredSourceKeyRequiresEveryPartInTheConflictTarget(t *testing.T) {
	ctx := testContext(t)
	f := newDocFixture(ctx, t)
	table := f.schema + ".items"
	f.exec(ctx, t, `CREATE TABLE %s.items (_id uuid PRIMARY KEY, tenant text COLLATE "C" NOT NULL)`, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items._id IS 'dsync-key:uuid-n-string'`, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items.tenant IS 'dsync-key:string'`, f.schema)
	sink, err := NewConn(ctx, PostgresSettings{URL: testDSN(t), SlotName: "partial_key"})
	require.NoError(t, err)
	t.Cleanup(sink.Teardown)
	row := doc(t, bson.M{"_id": "abcd1234567812341234567890abcdef", "tenant": "West"})
	require.ErrorContains(t, writeDocs(ctx, sink, table, row), "primary key")
	lister := newKeyLister(f.pool, map[string]string{"db.col": table})
	require.ErrorContains(t, lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, []string{"tenant"}, 2, func([][]bson.RawValue) error { return nil }), "primary key")
}

func TestNativeSourceKeyRejectsCaseInsensitiveShardEquality(t *testing.T) {
	ctx := testContext(t)
	f := newDocFixture(ctx, t)
	var icu bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_catalog.pg_collation WHERE collprovider = 'i')`).Scan(&icu))
	if !icu {
		t.Skip("requires an ICU collation")
	}
	f.exec(ctx, t, `CREATE COLLATION %s.fold (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`, f.schema)
	f.exec(ctx, t, `CREATE TABLE %s.items (_id uuid, tenant text COLLATE %s.fold, PRIMARY KEY (tenant, _id))`, f.schema, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items._id IS 'dsync-key:uuid-n-string'`, f.schema)
	f.exec(ctx, t, `COMMENT ON COLUMN %s.items.tenant IS 'dsync-key:string'`, f.schema)
	table := f.schema + ".items"
	sink, err := NewConn(ctx, PostgresSettings{URL: testDSN(t), SlotName: "folded_key"})
	require.NoError(t, err)
	t.Cleanup(sink.Teardown)
	row := doc(t, bson.M{"_id": "abcd1234567812341234567890abcdef", "tenant": "West"})
	t.Run("write", func(t *testing.T) {
		require.ErrorContains(t, writeDocs(ctx, sink, table, row), "collation")
	})
	t.Run("witness", func(t *testing.T) {
		lister := newKeyLister(f.pool, map[string]string{"db.col": table})
		require.ErrorContains(t, lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, []string{"tenant"}, 2, func([][]bson.RawValue) error { return nil }), "collation")
	})
}

func TestKeyListerRejectsATableWhoseKeyDiffersFromTheShardKey(t *testing.T) {
	ctx := testContext(t)
	f := newDocFixture(ctx, t)
	f.exec(ctx, t, `CREATE TABLE %s.items (id text PRIMARY KEY, doc jsonb NOT NULL)`, f.schema)
	lister := newKeyLister(f.pool, map[string]string{"db.col": f.schema + ".items"})

	err := lister.ScanKeys(ctx, iface.Namespace{Db: "db", Col: "col"}, []string{"tenant"}, 2, func([][]bson.RawValue) error { return nil })

	require.ErrorContains(t, err, "tenant")
}
