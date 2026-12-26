// Command gen writes params_gen.go from the antiSMASH parameter schema.
// Run it with go generate from the module root.
package main

import (
	"bytes"
	_ "embed"
	"fmt"
	"go/format"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"text/template"

	"github.com/BurntSushi/toml"
)

const (
	schemaPath    = "../schema/parameters.toml"
	outputPath    = "params_gen.go"
	schemaVersion = 1
)

//go:embed params.go.tmpl
var paramsTemplate string

type schema struct {
	SchemaVersion int                  `toml:"schema_version"`
	Parameters    map[string]parameter `toml:"parameters"`
}

type parameter struct {
	Type        string   `toml:"type"`
	Values      any      `toml:"values"`
	Nullable    bool     `toml:"nullable"`
	Description string   `toml:"description"`
	Introduced  int      `toml:"introduced"`
	Removed     int      `toml:"removed"`
	FormerNames []string `toml:"former_names"`
}

// field is what the template needs to know about a parameter.
type field struct {
	Name        string // database field, e.g. rre_cutoff
	GoName      string // struct field, e.g. RreCutoff
	Description string
	FormerNames []string
	GoType      string
	Kind        string // suffix of the codec functions, e.g. Float
	Required    bool   // an enum that can't be unset
	Values      []string
}

func main() {
	log.SetFlags(0)
	log.SetPrefix("gen: ")

	fields, err := loadFields(schemaPath)
	if err != nil {
		log.Fatal(err)
	}

	tmpl := template.Must(template.New("params").Parse(paramsTemplate))
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, fields); err != nil {
		log.Fatal(err)
	}
	source, err := format.Source(buf.Bytes())
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(outputPath, source, 0o644); err != nil {
		log.Fatal(err)
	}
}

func loadFields(path string) ([]field, error) {
	var s schema
	meta, err := toml.DecodeFile(path, &s)
	if err != nil {
		return nil, err
	}
	for _, key := range meta.Undecoded() {
		// parameters.<name>.values.<version> is read as part of values
		if len(key) == 4 && key[2] == "values" {
			continue
		}
		return nil, fmt.Errorf("unknown key in schema: %s", key)
	}
	if s.SchemaVersion != schemaVersion {
		return nil, fmt.Errorf("unsupported schema_version %d, expected %d", s.SchemaVersion, schemaVersion)
	}

	var fields []field
	for _, name := range slices.Sorted(maps.Keys(s.Parameters)) {
		param := s.Parameters[name]
		f := field{
			Name:        name,
			GoName:      goName(name),
			Description: param.Description,
			FormerNames: param.FormerNames,
		}
		switch param.Type {
		case "bool":
			f.GoType, f.Kind = "bool", "Bool"
		case "int":
			f.GoType, f.Kind = "int", "Int"
		case "float":
			f.GoType, f.Kind = "float64", "Float"
		case "string":
			f.GoType, f.Kind = "string", "String"
		case "enum":
			f.GoType, f.Kind = "string", "String"
			f.Required = !param.Nullable
			f.Values = enumValues(param.Values)
			if len(f.Values) == 0 {
				return nil, fmt.Errorf("enum parameter %s has no values", name)
			}
		default:
			return nil, fmt.Errorf("parameter %s has unknown type %q", name, param.Type)
		}
		fields = append(fields, f)
	}
	return fields, nil
}

// enumValues collects the values of all antiSMASH versions, so stored jobs
// stay readable. They are either a list or a table of lists by version.
func enumValues(values any) []string {
	var found []string
	switch values := values.(type) {
	case []any:
		for _, value := range values {
			found = append(found, fmt.Sprint(value))
		}
	case map[string]any:
		for _, list := range values {
			found = append(found, enumValues(list)...)
		}
	}
	slices.Sort(found)
	return slices.Compact(found)
}

// goName turns rre_cutoff into RreCutoff.
func goName(name string) string {
	var b strings.Builder
	for part := range strings.SplitSeq(name, "_") {
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}
