package introspection

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseEnumValuesSimple(t *testing.T) {
	values, err := parseEnumValues("enum('a','b','c')")
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, values)
}

func TestParseEnumValuesEscapes(t *testing.T) {
	// TiDB only doubles a quote. A backslash is part of the label, also before a quote.
	values, err := parseEnumValues(`ENUM('it''s','back\slash','two\\','\','\''','a,b','end\')`)
	assert.NoError(t, err)
	assert.Equal(t, []string{"it's", `back\slash`, `two\\`, `\`, `\'`, "a,b", `end\`}, values)
}

func TestParseEnumValuesEmptyString(t *testing.T) {
	values, err := parseEnumValues("ENUM('')")
	assert.NoError(t, err)
	assert.Equal(t, []string{""}, values)
}

func TestParseEnumValuesSingleValue(t *testing.T) {
	values, err := parseEnumValues("ENUM('only')")
	assert.NoError(t, err)
	assert.Equal(t, []string{"only"}, values)
}

func TestParseEnumValuesWhitespace(t *testing.T) {
	values, err := parseEnumValues("ENUM( 'a' , 'b' )")
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, values)
}

func TestParseSetValuesSimple(t *testing.T) {
	values, err := parseSetValues("set('red','green','blue')")
	assert.NoError(t, err)
	assert.Equal(t, []string{"red", "green", "blue"}, values)
}

func TestParseSetValuesEscapes(t *testing.T) {
	values, err := parseSetValues(`SET('a\','b\c','it''s')`)
	assert.NoError(t, err)
	assert.Equal(t, []string{`a\`, `b\c`, "it's"}, values)
}
