package proto // import "github.com/databricks-solutions/zerobus-ingest-examples/example_clients/otel_zerobus_exporter/zerobusexporter/internal/proto"

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// Render prints a table's file descriptor as .proto source. The otel_*_v2.proto
// files are this output.
func Render(t Table) string {
	var b strings.Builder
	b.WriteString("// Rendered from internal/proto/descriptors.go by TestProtoFilesInSync. Do not edit.\n")
	b.WriteString("// Columns follow the documented v2 CREATE TABLE statement for this table.\n")
	fmt.Fprintf(&b, "syntax = \"proto2\";\n\npackage %s;\n\n", t.File.Package())
	renderMessage(&b, t.Row, "")
	return b.String()
}

func renderMessage(b *strings.Builder, m protoreflect.MessageDescriptor, indent string) {
	fmt.Fprintf(b, "%smessage %s {\n", indent, m.Name())
	for i := 0; i < m.Messages().Len(); i++ {
		renderMessage(b, m.Messages().Get(i), indent+"  ")
	}
	for i := 0; i < m.Fields().Len(); i++ {
		f := m.Fields().Get(i)
		label := "optional"
		if f.Cardinality() == protoreflect.Repeated {
			label = "repeated"
		}
		typ := f.Kind().String()
		if f.Kind() == protoreflect.MessageKind {
			typ = string(f.Message().Name())
		}
		fmt.Fprintf(b, "%s  %s %s %s = %d;\n", indent, label, typ, f.Name(), f.Number())
	}
	fmt.Fprintf(b, "%s}\n", indent)
}
