package postgres

import (
	"encoding/json"
	"net/netip"
	"reflect"
	"testing"

	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/jackc/pgx/v5/pgtype"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestColumnModeUUIDAndNUL(t *testing.T) {
	bytes := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	legacy := bson.Binary{Subtype: bson.TypeBinaryUUIDOld, Data: bytes}
	standard := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: bytes}
	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: legacy},
		{Key: "name", Value: "a\x00b"},
		{Key: "payload", Value: bson.D{{Key: "uuid", Value: standard}, {Key: "legacy", Value: bson.A{legacy, "x\x00y"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	clean, err := stripColumnNUL(doc, []string{"_id"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := bsonToMap(NewBSONRegistry(), clean, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if got["name"] != "ab" {
		t.Fatalf("name = %#v", got["name"])
	}
	if got["_id"].(columnUUID).String() != "03020100-0504-0706-0809-0a0b0c0d0e0f" {
		t.Fatalf("ID = %#v", got["_id"])
	}
	payload, err := json.Marshal(got["payload"])
	if err != nil {
		t.Fatal(err)
	}
	if string(payload) != `{"legacy":["03020100-0504-0706-0809-0a0b0c0d0e0f","xy"],"uuid":"00010203-0405-0607-0809-0a0b0c0d0e0f"}` {
		t.Fatalf("payload = %s", payload)
	}
	if _, err := bsonToMap(NewBSONRegistry(), clean, true, false); err == nil {
		t.Fatal("legacy UUID accepted without flag")
	}
	if err := (sourceKeyFormats{"_id": "uuid-n-string"}).checkDocument(doc, nil, true); err == nil {
		t.Fatal("binary key accepted as a string key")
	}
	var keys sourceKeyFormats
	if err := keys.add("_id", "uuid", "dsync-key:csharp-legacy-uuid", false); err != nil {
		t.Fatal(err)
	}
	query, err := keys.scanQuery("public.items", []string{"_id"}, nil)
	if err != nil || query != `SELECT ARRAY['l:' || "_id"::text] FROM "public"."items" ORDER BY "_id"` {
		t.Fatalf("witness query = %s, error = %v", query, err)
	}
	witnessID, err := decodeID("l:03020100-0504-0706-0809-0a0b0c0d0e0f")
	if err != nil || !reflect.DeepEqual(witnessID, bson.Raw(doc).Lookup("_id")) {
		t.Fatalf("witness ID = %v, error = %v", witnessID, err)
	}
	update := &adiomv1.Update{Type: adiomv1.UpdateType_UPDATE_TYPE_DELETE, Id: []*adiomv1.BsonValue{{Name: "_id", Type: uint32(witnessID.Type), Data: witnessID.Value}}}
	ops, err := planPostgresUpdates(NewBSONRegistry(), sinkTableMetadata{PrimaryKey: []string{"_id"}, SourceKeys: keys, Columns: []sinkColumnMetadata{{Name: "_id"}}}, true, true, []*adiomv1.Update{update})
	if err != nil || len(ops) != 1 || !ops[0].delete || ops[0].values[0] != got["_id"] {
		t.Fatalf("delete = %#v, error = %v", ops, err)
	}
	if err := keys.checkDocument(doc, nil, true); err != nil {
		t.Fatal(err)
	}
	if err := keys.checkDocument(doc, nil, false); err == nil {
		t.Fatal("legacy key accepted without flag")
	}
	for _, key := range []string{"_id", "tenant"} {
		bad, err := bson.Marshal(bson.D{{Key: key, Value: "a\x00b"}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stripColumnNUL(bad, []string{key}); err == nil {
			t.Fatalf("NUL in key %q accepted", key)
		}
	}
	badID, err := bson.Marshal(bson.M{"_id": bson.M{"part": "x\x00y"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stripColumnNUL(badID, []string{"tenant"}); err == nil {
		t.Fatal("NUL in source _id accepted")
	}
}

func TestColumnModeCDCKeyConversion(t *testing.T) {
	legacy := bson.Binary{Subtype: bson.TypeBinaryUUIDOld, Data: []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}}
	typ, data, err := bson.MarshalValue(legacy)
	if err != nil {
		t.Fatal(err)
	}
	id := []*adiomv1.BsonValue{{Type: uint32(typ), Data: data}}
	values, err := fromMongoID(NewBSONRegistry(), id, []string{"_id"}, true)
	if err != nil || values[0].(columnUUID).String() != "03020100-0504-0706-0809-0a0b0c0d0e0f" {
		t.Fatalf("values = %#v, error = %v", values, err)
	}
	if _, err := fromMongoID(NewBSONRegistry(), id, []string{"_id"}, false); err == nil {
		t.Fatal("legacy UUID accepted without flag")
	}
	typ, data, err = bson.MarshalValue(bson.D{{Key: "nested", Value: "x\x00y"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fromMongoID(NewBSONRegistry(), []*adiomv1.BsonValue{{Type: uint32(typ), Data: data}}, []string{"_id"}, true); err == nil {
		t.Fatal("NUL in nested primary key accepted")
	}
}

func TestColumnUUIDWireFormats(t *testing.T) {
	binary := bson.Binary{Subtype: bson.TypeBinaryUUIDOld, Data: []byte{3, 2, 1, 0, 5, 4, 7, 6, 8, 9, 10, 11, 12, 13, 14, 15}}
	const uuidText = "00010203-0405-0607-0809-0a0b0c0d0e0f"
	reg := NewBSONRegistry()
	codecs := pgtype.NewMap()
	for _, tc := range []struct {
		key  any
		json string
	}{
		{binary, `"` + uuidText + `"`},
		{bson.D{{Key: "ids", Value: bson.A{binary}}}, `{"ids":["` + uuidText + `"]}`},
	} {
		raw, err := bson.Marshal(bson.M{"_id": tc.key})
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := bsonToMap(reg, raw, true, true)
		if err != nil {
			t.Fatal(err)
		}
		parts, err := fromMongoID(reg, []*adiomv1.BsonValue{idPart(t, "_id", tc.key)}, []string{"_id"}, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []any{snapshot["_id"], parts[0]} {
			wire, err := codecs.Encode(pgtype.JSONBOID, pgtype.TextFormatCode, value, nil)
			if err != nil || string(wire) != tc.json {
				t.Errorf("jsonb = %s, want %s, error = %v", wire, tc.json, err)
			}
		}
	}
}

func TestColumnModeJSONBWrites(t *testing.T) {
	meta := sinkTableMetadata{
		Columns:    []sinkColumnMetadata{{Name: "_id", DatabaseType: "text"}, {Name: "Value", DatabaseType: "jsonb"}},
		PrimaryKey: []string{"_id"},
		SourceKeys: sourceKeyFormats{"_id": "string"},
	}
	reg := NewBSONRegistry()
	codecs := pgtype.NewMap()
	const id = "attempt-1"
	for _, tc := range []struct {
		value any
		want  string
	}{
		{"sent", `"sent"`}, {"false", `"false"`}, {`{"sent":true}`, `"{\"sent\":true}"`},
		{true, "true"}, {int32(42), "42"}, {nil, "null"},
		{bson.Binary{Data: []byte("abc")}, `"YWJj"`},
		{bson.M{"data": bson.Binary{Data: []byte("abc")}}, `{"data":"YWJj"}`},
		{bson.A{bson.Binary{Data: []byte{1, 2}}}, `["AQI="]`},
		{bson.A{bson.Binary{}}, `[""]`},
		{bson.A{bson.Binary{Subtype: bson.TypeBinaryMD5, Data: []byte("abc")}}, `[{"Subtype":5,"Data":"YWJj"}]`},
	} {
		raw := rawDoc(t, bson.M{"_id": id, "Value": tc.value})
		doc, err := bsonToMap(reg, raw, true, false)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := planPostgresUpsert(meta, doc, 0)
		if err != nil {
			t.Errorf("snapshot %v: %v", tc.value, err)
			continue
		}
		parts := []*adiomv1.BsonValue{idPart(t, "_id", id)}
		ops, err := planPostgresUpdates(reg, meta, true, false, []*adiomv1.Update{
			upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_INSERT, parts, raw),
			upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_UPDATE, parts, raw),
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, op := range append(ops, snapshot) {
			wire, err := codecs.Encode(pgtype.JSONBOID, pgtype.TextFormatCode, op.values[1], nil)
			if err != nil || string(wire) != tc.want || op.values[0] != id {
				t.Errorf("key = %v, jsonb = %s, want %s, error = %v", op.values[0], wire, tc.want, err)
			}
		}
	}
}

func TestBSONToMapConvertsBinaryValues(t *testing.T) {
	uuidBytes := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	doc, err := bson.Marshal(bson.D{
		{Key: "bytes", Value: bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: []byte("data")}},
		{Key: "uuid", Value: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: uuidBytes}},
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := bsonToMap(NewBSONRegistry(), doc, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got["bytes"], []byte("data")) {
		t.Fatalf("bytes = %#v", got["bytes"])
	}
	wire, err := pgtype.NewMap().Encode(pgtype.UUIDOID, pgtype.BinaryFormatCode, got["uuid"], nil)
	if err != nil || !reflect.DeepEqual(wire, uuidBytes) {
		t.Fatalf("uuid = %x, want %x, error = %v", wire, uuidBytes, err)
	}
}

func TestBSONToMapRejectsNestedLegacyUUIDWithoutFlag(t *testing.T) {
	legacy := bson.Binary{Subtype: bson.TypeBinaryUUIDOld, Data: make([]byte, 16)}
	doc, err := bson.Marshal(bson.D{{Key: "payload", Value: bson.D{{Key: "items", Value: bson.A{legacy}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bsonToMap(NewBSONRegistry(), doc, false, false); err == nil {
		t.Fatal("nested legacy UUID accepted without flag")
	}
}

func TestBSONToMapRejectsLegacyUUID(t *testing.T) {
	doc, err := bson.Marshal(bson.D{{
		Key: "uuid",
		Value: bson.Binary{
			Subtype: bson.TypeBinaryUUIDOld,
			Data:    []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bsonToMap(NewBSONRegistry(), doc, false, false); err == nil {
		t.Fatal("expected legacy UUID subtype to be rejected")
	}
}

func TestBSONToMapPreservesIDForDestinationColumn(t *testing.T) {
	doc, err := bson.Marshal(bson.D{{Key: "_id", Value: "source-id"}, {Key: "value", Value: "data"}})
	if err != nil {
		t.Fatal(err)
	}

	got, err := bsonToMap(NewBSONRegistry(), doc, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if got["_id"] != "source-id" {
		t.Fatalf("_id = %#v", got["_id"])
	}
}

func TestMarshalWithRegistryNormalizesPostgresNetworkTypes(t *testing.T) {
	prefix := netip.MustParsePrefix("192.0.2.0/24")
	doc, err := marshalWithRegistry(NewBSONRegistry(), map[string]interface{}{"network": prefix})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	if err := bson.Unmarshal(doc, &got); err != nil {
		t.Fatal(err)
	}
	if got["network"] != prefix.String() {
		t.Fatalf("network = %#v, want %q", got["network"], prefix.String())
	}
}

func TestMarshalValueWithRegistryNormalizesPostgresNetworkTypes(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "address", value: netip.MustParseAddr("192.0.2.1"), want: "192.0.2.1"},
		{name: "prefix", value: netip.MustParsePrefix("192.0.2.0/24"), want: "192.0.2.0/24"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			typ, data, err := marshalValueWithRegistry(NewBSONRegistry(), test.value)
			if err != nil {
				t.Fatal(err)
			}
			var got string
			if err := bson.UnmarshalValue(typ, data, &got); err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("network ID = %q, want %q", got, test.want)
			}
		})
	}
}

func TestBSONRegistryEncodesPostgresUUIDAsUUID(t *testing.T) {
	uuid := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	typ, data, err := marshalValueWithRegistry(NewBSONRegistry(), uuid)
	if err != nil {
		t.Fatal(err)
	}
	var got bson.Binary
	if err := bson.UnmarshalValue(typ, data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Subtype != bson.TypeBinaryUUID || !reflect.DeepEqual(got.Data, uuid[:]) {
		t.Fatalf("binary = %#v", got)
	}
}

func TestObjectIDSourceKey(t *testing.T) {
	var keys sourceKeyFormats
	if err := keys.add("_id", "text", "dsync-key:objectid", false); err != nil {
		t.Fatal(err)
	}
	if err := (&sourceKeyFormats{}).add("_id", "uuid", "dsync-key:objectid", false); err == nil {
		t.Fatal("objectid accepted for a uuid column")
	}
	oid := bson.NewObjectID()
	for name, value := range map[string]any{"string": oid.Hex(), "int": int32(1)} {
		doc, err := bson.Marshal(bson.D{{Key: "_id", Value: value}})
		if err != nil {
			t.Fatal(err)
		}
		if err := keys.checkDocument(doc, nil, false); err == nil {
			t.Fatalf("%s accepted as an ObjectId key", name)
		}
	}
	doc, err := bson.Marshal(bson.D{{Key: "_id", Value: oid}})
	if err != nil || keys.checkDocument(doc, nil, false) != nil {
		t.Fatalf("ObjectId key rejected, error = %v", err)
	}
	payload, err := bson.Marshal(bson.M{"_id": oid, "payload": oid})
	if err != nil {
		t.Fatal(err)
	}
	values, err := bsonToMap(NewBSONRegistry(), payload, true, false)
	if err != nil {
		t.Fatal(err)
	}
	meta := sinkTableMetadata{PrimaryKey: []string{"_id"}, SourceKeys: keys, Columns: []sinkColumnMetadata{{Name: "_id"}, {Name: "payload"}}}
	op, err := planPostgresUpsert(meta, values, 0)
	if err != nil {
		t.Fatal(err)
	}
	if op.values[0] != oid.Hex() {
		t.Fatalf("snapshot key = %#v", op.values[0])
	}
	encoded, err := pgtype.NewMap().Encode(pgtype.JSONBOID, pgtype.TextFormatCode, op.values[1], nil)
	if err != nil || string(encoded) != `"`+oid.Hex()+`"` {
		t.Fatalf("jsonb payload = %s, error = %v", encoded, err)
	}
	query, err := keys.scanQuery("public.items", []string{"_id"}, nil)
	if err != nil || query != `SELECT ARRAY['o:' || "_id"] FROM "public"."items" ORDER BY "_id"` {
		t.Fatalf("witness query = %s, error = %v", query, err)
	}
	witnessID, err := decodeID("o:" + oid.Hex())
	if err != nil || !reflect.DeepEqual(witnessID, bson.Raw(doc).Lookup("_id")) {
		t.Fatalf("witness ID = %v, error = %v", witnessID, err)
	}
	update := &adiomv1.Update{Type: adiomv1.UpdateType_UPDATE_TYPE_DELETE, Id: []*adiomv1.BsonValue{{Name: "_id", Type: uint32(witnessID.Type), Data: witnessID.Value}}}
	ops, err := planPostgresUpdates(NewBSONRegistry(), meta, true, false, []*adiomv1.Update{update})
	if err != nil || len(ops) != 1 || !ops[0].delete || ops[0].values[0] != oid.Hex() {
		t.Fatalf("delete = %#v, error = %v", ops, err)
	}
}

func TestObjectIDOrStringSourceKey(t *testing.T) {
	var keys sourceKeyFormats
	if err := keys.add("_id", "text", "dsync-key:objectid-or-string", false); err != nil {
		t.Fatal(err)
	}
	if err := (&sourceKeyFormats{}).add("_id", "uuid", "dsync-key:objectid-or-string", false); err == nil {
		t.Fatal("objectid-or-string accepted for a uuid column")
	}
	oid := bson.NewObjectID()
	for name, tc := range map[string]struct {
		value any
		ok    bool
	}{
		"objectid":      {oid, true},
		"plain string":  {"order-1", true},
		"upper hex":     {"507F1F77BCF86CD799439011", true},
		"short hex":     {"507f1f77bcf86cd7994390", true},
		"ambiguous hex": {oid.Hex(), false},
		"int":           {int32(1), false},
	} {
		if err := keys.checkDocument(mustMarshalID(t, tc.value), nil, false); (err == nil) != tc.ok {
			t.Fatalf("%s: error = %v", name, err)
		}
	}
	if keys.postgresValue("_id", oid) != oid.Hex() || keys.postgresValue("_id", "order-1") != "order-1" {
		t.Fatal("unexpected postgres key value")
	}
	query, err := keys.scanQuery("public.items", []string{"_id"}, nil)
	if err != nil || query != `SELECT ARRAY[CASE WHEN "_id" ~ '^[0-9a-f]{24}$' THEN 'o:' ELSE 's:' END || "_id"] FROM "public"."items" ORDER BY "_id"` {
		t.Fatalf("witness query = %s, error = %v", query, err)
	}
	keys["tenant"] = "string"
	meta := sinkTableMetadata{
		SourceKeys: keys, PrimaryKey: []string{"tenant", "_id"},
		Columns: []sinkColumnMetadata{{Name: "_id"}, {Name: "tenant"}},
	}
	reg := NewBSONRegistry()
	for tagged, id := range map[string]any{"o:" + oid.Hex(): oid, "s:507F1F77BCF86CD799439011": "507F1F77BCF86CD799439011"} {
		doc := rawDoc(t, bson.D{{Key: "_id", Value: id}, {Key: "tenant", Value: "west"}})
		got, err := decodeID(tagged)
		if err != nil || !reflect.DeepEqual(got, bson.Raw(doc).Lookup("_id")) {
			t.Fatalf("decode %q = %v, error = %v", tagged, got, err)
		}
		tenant := idPart(t, "tenant", "west")
		parts := []*adiomv1.BsonValue{idPart(t, "_id", id), tenant}
		witnessID := &adiomv1.BsonValue{Name: "_id", Type: uint32(got.Type), Data: got.Value}
		ops, err := planPostgresUpdates(reg, meta, true, false, []*adiomv1.Update{
			upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_INSERT, parts, doc),
			upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_UPDATE, parts, doc),
			deleteUpdate(witnessID, tenant),
		})
		if err != nil || len(ops) != 3 || !ops[2].delete {
			t.Fatalf("operations for %q = %#v, error = %v", tagged, ops, err)
		}
		for _, op := range ops {
			if !reflect.DeepEqual(op.columns, meta.PrimaryKey) || !reflect.DeepEqual(op.values, []any{"west", tagged[2:]}) {
				t.Fatalf("operation for %q has columns %v and values %v", tagged, op.columns, op.values)
			}
		}
	}
	if _, err := planPostgresUpdates(reg, meta, true, false, []*adiomv1.Update{
		deleteUpdate(idPart(t, "_id", oid.Hex()), idPart(t, "tenant", "west")),
	}); err == nil {
		t.Fatal("accepted ambiguous string delete")
	}
}

func mustMarshalID(t *testing.T, id any) []byte {
	doc, err := bson.Marshal(bson.D{{Key: "_id", Value: id}})
	if err != nil {
		t.Fatal(err)
	}
	return doc
}
