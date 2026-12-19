package postgres

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestPlanPostgresUpsertDecodesBase64(t *testing.T) {
	c := conn{sinkMetadata: map[string]sinkTableMetadata{"items": {
		PrimaryKey: []string{"id"},
		Columns: []sinkColumnMetadata{
			{Name: "id"},
			{Name: "etag", DatabaseType: "bytea", Nullable: true, ColumnComment: "dsync-decode:base64"},
			{Name: "raw", DatabaseType: "bytea"},
		},
	}}}
	meta, err := c.sinkTable("items")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ input, want any }{
		{"AP8=", []byte{0, 255}},
		{"", []byte{}},
		{[]byte("AP8="), []byte("AP8=")},
		{nil, nil},
	} {
		op, err := planPostgresUpsert(meta, map[string]any{"id": 1, "etag": tc.input, "raw": []byte("AP8=")}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(op.values, []any{1, tc.want, []byte("AP8=")}) {
			t.Fatalf("input %#v: values = %#v", tc.input, op.values)
		}
	}
	for _, input := range []any{"AP8", "AP9=", "AP8=\n", "AP\r\n8=", "AP\r8=", "AQID!!!!", int32(7)} {
		_, err := planPostgresUpsert(meta, map[string]any{"id": 1, "etag": input, "raw": []byte("AP8=")}, 0)
		if err == nil || !strings.Contains(err.Error(), "etag") {
			t.Fatalf("input %#v: expected etag error, got %v", input, err)
		}
	}

	_, err = planPostgresUpsert(meta, map[string]any{"id": 1, "raw": "AP8="}, 0)
	if err == nil || !strings.Contains(err.Error(), `"raw"`) || !strings.Contains(err.Error(), "COMMENT 'dsync-decode:base64'") {
		t.Fatalf("expected decode comment hint for raw, got %v", err)
	}

	data := rawDoc(t, bson.D{{Key: "etag", Value: "AP\x008="}, {Key: "raw", Value: []byte("AP8=")}})
	update := upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_UPDATE, []*adiomv1.BsonValue{idPart(t, "", int32(1))}, data)
	_, err = planPostgresUpdates(NewBSONRegistry(), meta, false, false, []*adiomv1.Update{update})
	if err == nil || !strings.Contains(err.Error(), `U+0000 in value at "etag"`) {
		t.Fatalf("expected NUL error for etag, got %v", err)
	}

	for _, input := range []bson.Binary{{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}, {Subtype: bson.TypeBinaryUserDefined, Data: []byte{1}}} {
		data := rawDoc(t, bson.D{{Key: "etag", Value: input}, {Key: "raw", Value: []byte("AP8=")}})
		update := upsertUpdate(adiomv1.UpdateType_UPDATE_TYPE_UPDATE, []*adiomv1.BsonValue{idPart(t, "", int32(1))}, data)
		_, err = planPostgresUpdates(NewBSONRegistry(), meta, false, false, []*adiomv1.Update{update})
		if err == nil || !strings.Contains(err.Error(), `"etag"`) {
			t.Fatalf("subtype %d: expected etag error, got %v", input.Subtype, err)
		}
	}
}

func TestByteaKeyRejectsStrings(t *testing.T) {
	meta := sinkTableMetadata{PrimaryKey: []string{"id"}, Columns: []sinkColumnMetadata{{Name: "id", DatabaseType: "bytea"}}}
	op, err := planPostgresUpsert(meta, map[string]any{"id": []byte{0, 255}}, 0)
	if err != nil || !reflect.DeepEqual(op.values, []any{[]byte{0, 255}}) {
		t.Fatalf("binary key: values = %#v, err = %v", op.values, err)
	}
	if _, err := planPostgresUpsert(meta, map[string]any{"id": "AP8="}, 0); err == nil || !strings.Contains(err.Error(), `"id"`) {
		t.Fatalf("upsert: expected id error, got %v", err)
	}
	_, err = planPostgresUpdates(NewBSONRegistry(), meta, false, false, []*adiomv1.Update{deleteUpdate(idPart(t, "", "AP8="))})
	if err == nil || !strings.Contains(err.Error(), `"id"`) {
		t.Fatalf("delete: expected id error, got %v", err)
	}
}

func TestSinkTableRejectsInvalidDecode(t *testing.T) {
	for _, tc := range []struct{ typ, key, comment string }{
		{"text", "id", "dsync-decode:base64"},
		{"bytea", "etag", "dsync-decode:base64"},
		{"bytea", "id", "dsync-decode"},
		{"bytea", "id", "dsync-decode:"},
		{"bytea", "id", "dsync-decode:hex"},
		{"bytea", "id", "dsync-decode=base64"},
	} {
		c := conn{sinkMetadata: map[string]sinkTableMetadata{"items": {
			PrimaryKey: []string{tc.key},
			Columns: []sinkColumnMetadata{
				{Name: "id"},
				{Name: "etag", DatabaseType: tc.typ, ColumnComment: tc.comment},
			},
		}}}
		if _, err := c.sinkTable("items"); err == nil || !strings.Contains(err.Error(), "etag") {
			t.Fatalf("%+v: expected etag error, got %v", tc, err)
		}
	}
}

func TestPlanPostgresUpsertUsesReplacementSemantics(t *testing.T) {
	metadata := sinkTableMetadata{
		Columns: []sinkColumnMetadata{
			{Name: "id", Identity: true, IdentityGeneration: "ALWAYS"},
			{Name: "name"},
			{Name: "status", HasDefault: true},
			{Name: "note", Nullable: true},
			{Name: "computed", Generated: true},
		},
		PrimaryKey: []string{"id"},
	}
	document := map[string]interface{}{
		"id":   int32(7),
		"name": "example",
	}
	operation, err := planPostgresUpsert(metadata, document, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !operation.overrideIdentity {
		t.Fatal("expected GENERATED ALWAYS identity override")
	}
	if !reflect.DeepEqual(operation.columns, []string{"id", "name", "note"}) {
		t.Fatalf("columns = %#v", operation.columns)
	}
	if !reflect.DeepEqual(operation.defaultColumns, []string{"status"}) {
		t.Fatalf("default columns = %#v", operation.defaultColumns)
	}
	if !reflect.DeepEqual(operation.values, []interface{}{int32(7), "example", nil}) {
		t.Fatalf("values = %#v", operation.values)
	}
	query := buildUpsertQuery("public.items", metadata.PrimaryKey, operation.columns, operation.defaultColumns, operation.overrideIdentity)
	for _, fragment := range []string{
		`INSERT INTO "public"."items" ("id", "name", "note") OVERRIDING SYSTEM VALUE`,
		`"name" = EXCLUDED."name"`,
		`"note" = EXCLUDED."note"`,
		`"status" = DEFAULT`,
	} {
		if !strings.Contains(query, fragment) {
			t.Fatalf("query %q does not contain %q", query, fragment)
		}
	}
}

func TestPlanPostgresUpsertRejectsInvalidDocuments(t *testing.T) {
	metadata := sinkTableMetadata{
		Columns:    []sinkColumnMetadata{{Name: "id"}, {Name: "required"}},
		PrimaryKey: []string{"id"},
	}
	tests := []struct {
		name     string
		document map[string]interface{}
		contains string
	}{
		{name: "missing key", document: map[string]interface{}{"required": "x"}, contains: `key field "id"`},
		{name: "missing required", document: map[string]interface{}{"id": 1}, contains: `required column "required"`},
		{name: "null required", document: map[string]interface{}{"id": 1, "required": nil}, contains: `cannot be null`},
		{name: "unknown column", document: map[string]interface{}{"id": 1, "required": "x", "extra": true}, contains: `column "extra" does not exist`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := planPostgresUpsert(metadata, test.document, 0)
			if err == nil || !strings.Contains(err.Error(), test.contains) {
				t.Fatalf("error = %v, want containing %q", err, test.contains)
			}
		})
	}
}

func TestPlanPostgresUpsertRejectsGeneratedPrimaryKey(t *testing.T) {
	_, err := planPostgresUpsert(sinkTableMetadata{
		Columns:    []sinkColumnMetadata{{Name: "id", Generated: true}},
		PrimaryKey: []string{"id"},
	}, map[string]interface{}{"id": 1}, 0)
	if err == nil || !strings.Contains(err.Error(), "generated primary key") {
		t.Fatalf("error = %v", err)
	}
}

func TestPlanPostgresUpsertRejectsSuppliedGeneratedNonKey(t *testing.T) {
	for _, column := range []sinkColumnMetadata{
		{Name: "computed", Generated: true},
		{Name: "generated_id", Identity: true},
	} {
		metadata := sinkTableMetadata{
			Columns:    []sinkColumnMetadata{{Name: "id"}, column},
			PrimaryKey: []string{"id"},
		}
		_, err := planPostgresUpsert(metadata, map[string]interface{}{
			"id":        int64(1),
			column.Name: "source value",
		}, 0)
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf(`column %q is generated by the destination`, column.Name)) {
			t.Fatalf("expected generated-column error for %q, got %v", column.Name, err)
		}
	}
}

func TestPlanPostgresUpsertAllowsOmittedGeneratedNonKey(t *testing.T) {
	metadata := sinkTableMetadata{
		Columns: []sinkColumnMetadata{
			{Name: "id"},
			{Name: "generated_id", Identity: true},
		},
		PrimaryKey: []string{"id"},
	}
	if _, err := planPostgresUpsert(metadata, map[string]interface{}{"id": int64(1)}, 0); err != nil {
		t.Fatalf("unexpected error for omitted generated column: %v", err)
	}
}

func TestWriteUpdatesUnknownIsNoop(t *testing.T) {
	c := &conn{sinkMetadata: map[string]sinkTableMetadata{
		"public.items": {Columns: []sinkColumnMetadata{{Name: "id"}}, PrimaryKey: []string{"id"}},
	}}
	_, err := c.WriteUpdates(context.Background(), connect.NewRequest(&adiomv1.WriteUpdatesRequest{
		Namespace: "public.items",
		Updates:   []*adiomv1.Update{{Type: adiomv1.UpdateType_UPDATE_TYPE_UNKNOWN}},
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func TestPostgresSinkRejectsPartialResultsAndUpdates(t *testing.T) {
	c := &conn{sinkMetadata: map[string]sinkTableMetadata{
		"public.items": {Columns: []sinkColumnMetadata{{Name: "id"}}, PrimaryKey: []string{"id"}},
	}}
	_, err := c.WriteData(context.Background(), connect.NewRequest(&adiomv1.WriteDataRequest{PartialWriteResults: true}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("WriteData error = %v", err)
	}
	_, err = c.WriteUpdates(context.Background(), connect.NewRequest(&adiomv1.WriteUpdatesRequest{
		Namespace: "public.items",
		Updates:   []*adiomv1.Update{{Type: adiomv1.UpdateType_UPDATE_TYPE_PARTIAL_UPDATE}},
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("WriteUpdates error = %v", err)
	}
}

func TestPostgresSinkReportsMalformedInputAsInvalidArgument(t *testing.T) {
	c := &conn{
		sinkMetadata: map[string]sinkTableMetadata{
			"public.items": {Columns: []sinkColumnMetadata{{Name: "id"}}, PrimaryKey: []string{"id"}},
		},
		bsonRegistry: NewBSONRegistry(),
	}
	_, err := c.WriteData(context.Background(), connect.NewRequest(&adiomv1.WriteDataRequest{
		Namespace: "public.items",
		Data:      [][]byte{{0x01, 0x02}},
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("WriteData error = %v", err)
	}
	_, err = c.WriteUpdates(context.Background(), connect.NewRequest(&adiomv1.WriteUpdatesRequest{
		Namespace: "public.items",
		Updates:   []*adiomv1.Update{{Type: adiomv1.UpdateType_UPDATE_TYPE_DELETE}},
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("WriteUpdates error = %v", err)
	}
}
