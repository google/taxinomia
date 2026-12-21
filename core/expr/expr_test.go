/*
SPDX-License-Identifier: Apache-2.0

Copyright 2024 The Taxinomia Authors
*/

package expr

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

// Test data for benchmarks
var testColumns = map[string][]interface{}{
	"price":      {10.5, 20.0, 15.75, 8.99, 100.0},
	"qty":        {5.0, 10.0, 3.0, 20.0, 1.0},
	"name":       {"Apple", "Banana", "Cherry", "Date", "Elderberry"},
	"category":   {"fruit", "fruit", "fruit", "fruit", "fruit"},
	"in_stock":   {1.0, 1.0, 0.0, 1.0, 0.0},
}

func makeColumnGetter(row int) ColumnGetter {
	return func(colName string, rowIndex uint32) (Value, error) {
		col, ok := testColumns[colName]
		if !ok {
			return NilValue(), fmt.Errorf("column not found: %s", colName)
		}
		idx := int(rowIndex) % len(col)
		switch v := col[idx].(type) {
		case float64:
			return NewFloat(v), nil
		case string:
			return NewString(v), nil
		default:
			return NilValue(), fmt.Errorf("unknown type")
		}
	}
}

// Basic functionality tests

func TestArithmetic(t *testing.T) {
	tests := []struct {
		expr     string
		expected float64
	}{
		{"1 + 2", 3},
		{"10 - 3", 7},
		{"4 * 5", 20},
		{"20 / 4", 5},
		{"7 // 2", 3},
		{"7 % 3", 1},
		{"2 ** 3", 8},
		{"(1 + 2) * 3", 9},
		{"-5", -5},
		{"--5", 5},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			compiled, err := Compile(tt.expr)
			if err != nil {
				t.Fatalf("compile error: %v", err)
			}
			bound := compiled.Bind(makeColumnGetter(0))
			val, err := bound.Eval(0)
			if err != nil {
				t.Fatalf("eval error: %v", err)
			}
			if !val.IsNumeric() || val.AsFloat() != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, val.AsFloat())
			}
		})
	}
}

func TestStringOperations(t *testing.T) {
	tests := []struct {
		expr     string
		expected string
	}{
		{`"hello" + " " + "world"`, "hello world"},
		{`"HELLO".lower()`, "hello"},
		{`"hello".upper()`, "HELLO"},
		{`"  trim  ".strip()`, "trim"},
		{`"hello".startswith("he")`, "True"},
		{`"hello".endswith("lo")`, "True"},
		{`"hello".contains("ll")`, "True"},
		{`"hello world".replace("world", "there")`, "hello there"},
		{`len("hello")`, "5"},
		{`str(123)`, "123"},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			compiled, err := Compile(tt.expr)
			if err != nil {
				t.Fatalf("compile error: %v", err)
			}
			bound := compiled.Bind(makeColumnGetter(0))
			val, err := bound.Eval(0)
			if err != nil {
				t.Fatalf("eval error: %v", err)
			}
			if val.AsString() != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, val.AsString())
			}
		})
	}
}

func TestComparisons(t *testing.T) {
	tests := []struct {
		expr     string
		expected bool
	}{
		{"1 == 1", true},
		{"1 != 2", true},
		{"1 < 2", true},
		{"2 > 1", true},
		{"1 <= 1", true},
		{"2 >= 2", true},
		{`"a" < "b"`, true},
		{`"hello" == "hello"`, true},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			compiled, err := Compile(tt.expr)
			if err != nil {
				t.Fatalf("compile error: %v", err)
			}
			bound := compiled.Bind(makeColumnGetter(0))
			val, err := bound.Eval(0)
			if err != nil {
				t.Fatalf("eval error: %v", err)
			}
			if val.AsBool() != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, val.AsBool())
			}
		})
	}
}

func TestLogical(t *testing.T) {
	tests := []struct {
		expr     string
		expected bool
	}{
		{"1 and 1", true},
		{"1 and 0", false},
		{"0 or 1", true},
		{"0 or 0", false},
		{"not 0", true},
		{"not 1", false},
		{"1 and 2 and 3", true},
		{"0 or 0 or 1", true},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			compiled, err := Compile(tt.expr)
			if err != nil {
				t.Fatalf("compile error: %v", err)
			}
			bound := compiled.Bind(makeColumnGetter(0))
			val, err := bound.Eval(0)
			if err != nil {
				t.Fatalf("eval error: %v", err)
			}
			if val.AsBool() != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, val.AsBool())
			}
		})
	}
}

func TestColumnAccess(t *testing.T) {
	compiled, err := Compile("price * qty")
	if err != nil {
		t.Fatalf("compile error: %v", err)
	}
	bound := compiled.Bind(makeColumnGetter(0))

	// Row 0: price=10.5, qty=5 -> 52.5
	val, err := bound.Eval(0)
	if err != nil {
		t.Fatalf("eval error: %v", err)
	}
	if val.AsFloat() != 52.5 {
		t.Errorf("expected 52.5, got %v", val.AsFloat())
	}
}

func TestFunctions(t *testing.T) {
	tests := []struct {
		expr     string
		expected string
	}{
		{"abs(-5)", "5"},
		{"round(3.7)", "4"},
		{"round(3.14159, 2)", "3.14"},
		{"min(5, 3, 8)", "3"},
		{"max(5, 3, 8)", "8"},
		{`concat("a", "b", "c")`, "abc"},
		{`upper("hello")`, "HELLO"},
		{`lower("HELLO")`, "hello"},
		{"int(3.9)", "3"},
		{"float(5)", "5"},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			compiled, err := Compile(tt.expr)
			if err != nil {
				t.Fatalf("compile error: %v", err)
			}
			bound := compiled.Bind(makeColumnGetter(0))
			val, err := bound.Eval(0)
			if err != nil {
				t.Fatalf("eval error: %v", err)
			}
			if val.AsString() != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, val.AsString())
			}
		})
	}
}

// Benchmarks

func BenchmarkCompileSimple(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, _ = Compile("price * qty")
	}
}

func BenchmarkCompileComplex(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, _ = Compile("(price * qty) + (price * 0.1) - 5")
	}
}

func BenchmarkCompileString(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, _ = Compile(`name.upper() + " - " + category`)
	}
}

func BenchmarkEvalSimple(b *testing.B) {
	compiled, _ := Compile("price * qty")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

func BenchmarkEvalComplex(b *testing.B) {
	compiled, _ := Compile("(price * qty) + (price * 0.1) - 5")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

func BenchmarkEvalString(b *testing.B) {
	compiled, _ := Compile(`name.upper() + " - " + category`)
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

func BenchmarkEvalComparison(b *testing.B) {
	compiled, _ := Compile("price > 10 and qty < 100")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

func BenchmarkEvalFunction(b *testing.B) {
	compiled, _ := Compile("round(price * qty, 2)")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

func BenchmarkEvalStringMethod(b *testing.B) {
	compiled, _ := Compile(`name.lower().replace("a", "x")`)
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(uint32(i % 5))
	}
}

// Benchmark with many rows to simulate real usage
func BenchmarkEval1000Rows(b *testing.B) {
	compiled, _ := Compile("price * qty")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for row := 0; row < 1000; row++ {
			_, _ = bound.Eval(uint32(row % 5))
		}
	}
}

func BenchmarkEval10000Rows(b *testing.B) {
	compiled, _ := Compile("price * qty")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for row := 0; row < 10000; row++ {
			_, _ = bound.Eval(uint32(row % 5))
		}
	}
}

// Compare compile+eval vs just eval (showing benefit of pre-compilation)
func BenchmarkCompileAndEval(b *testing.B) {
	getter := makeColumnGetter(0)
	for i := 0; i < b.N; i++ {
		compiled, _ := Compile("price * qty")
		bound := compiled.Bind(getter)
		_, _ = bound.Eval(0)
	}
}

func BenchmarkPrecompiledEval(b *testing.B) {
	compiled, _ := Compile("price * qty")
	bound := compiled.Bind(makeColumnGetter(0))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = bound.Eval(0)
	}
}

// date() and datetime() write a fixed point in time; it compares with
// other datetimes and works with the date functions.
func TestDateLiteral(t *testing.T) {
	for _, tt := range []struct {
		expr string
		want bool
	}{
		{`date("2024-03-01") > date("2024-01-01")`, true},
		{`date("2024-01-01") == datetime("2024-01-01 00:00:00")`, true},
		{`date_add(date("2024-01-01"), duration(1, "days")) == date("2024-01-02")`, true},
		{`date_diff(date("2024-01-11"), date("2024-01-01"), "days") == 10`, true},
	} {
		compiled, err := Compile(tt.expr)
		if err != nil {
			t.Fatalf("%s: compile: %v", tt.expr, err)
		}
		val, err := compiled.Bind(makeColumnGetter(0)).Eval(0)
		if err != nil {
			t.Fatalf("%s: eval: %v", tt.expr, err)
		}
		if val.AsBool() != tt.want {
			t.Errorf("%s = %v, want %v", tt.expr, val.AsBool(), tt.want)
		}
	}
	if _, err := mustEval(t, `date(5 > 3)`); err == nil {
		t.Errorf("date(bool): want an error")
	}
}

func mustEval(t *testing.T, src string) (Value, error) {
	t.Helper()
	compiled, err := Compile(src)
	if err != nil {
		return NilValue(), err
	}
	return compiled.Bind(makeColumnGetter(0)).Eval(0)
}

func TestReplaceLimits(t *testing.T) {
	// Small legitimate uses of function and method replace(), including old == "".
	for _, tt := range []struct {
		src  string
		want string
	}{
		{`replace("hello world", "world", "there")`, "hello there"},
		{`"hello".replace("l", "L")`, "heLLo"},
		{`replace("ab", "", "-")`, "-a-b-"},
		{`"ab".replace("", "-")`, "-a-b-"},
		{`replace("abc", "z", "xxxxxxxxxx")`, "abc"},
		{`replace("abc", "a", "a")`, "abc"},
	} {
		val, err := mustEval(t, tt.src)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tt.src, err)
		}
		if val.AsString() != tt.want {
			t.Errorf("%s = %q, want %q", tt.src, val.AsString(), tt.want)
		}
	}

	// Nested replace(..., "", ...) exponential amplification must fail cleanly.
	nestedEmpty := `"a"`
	for i := 0; i < 10; i++ {
		nestedEmpty = fmt.Sprintf(`replace(%s, "", "aaaaaaaaaa")`, nestedEmpty)
	}
	if _, err := mustEval(t, nestedEmpty); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("nested replace(..., \"\", ...): err = %v, want maximum length error", err)
	}

	// Chained method .replace() exponential amplification must fail cleanly.
	chainedMethod := `"aaaaaaaaaa"`
	for i := 0; i < 8; i++ {
		chainedMethod += `.replace("a", "aaaaaaaaaa")`
	}
	if _, err := mustEval(t, chainedMethod); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("chained .replace() amplification: err = %v, want maximum length error", err)
	}

	// Single-step amplification from a column value (1000 * 100 > maxStringResultBytes).
	evalWithCols := func(src string, cols map[string]string) (Value, error) {
		compiled, err := Compile(src)
		if err != nil {
			t.Fatalf("compile %s: %v", src, err)
		}
		return compiled.Bind(func(colName string, _ uint32) (Value, error) {
			return NewString(cols[colName]), nil
		}).Eval(0)
	}

	if _, err := evalWithCols(`replace(s, "a", repl)`, map[string]string{
		"s":    strings.Repeat("a", 1000),
		"repl": strings.Repeat("b", 100),
	}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("single-step replace() amplification: err = %v, want maximum length error", err)
	}

	// Exact boundary: maxStringResultBytes succeeds, maxStringResultBytes+1 fails.
	half := maxStringResultBytes / 2
	val, err := evalWithCols(`replace(s, "a", repl)`, map[string]string{
		"s":    "aa",
		"repl": strings.Repeat("x", half),
	})
	if err != nil {
		t.Fatalf("replace at exact limit failed: %v", err)
	}
	if len(val.AsString()) != maxStringResultBytes {
		t.Errorf("len = %d, want %d", len(val.AsString()), maxStringResultBytes)
	}

	if _, err := evalWithCols(`replace(s, "a", repl)`, map[string]string{
		"s":    "aaa",
		"repl": strings.Repeat("x", half),
	}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("replace over limit: err = %v, want maximum length error", err)
	}

	// Exact boundary with old == "" and multi-byte UTF-8:
	// "é" is 2 bytes, 1 rune -> strings.Count("é", "") == 2 -> len = 2 + 2*len(repl).
	exactRepl := (maxStringResultBytes - 2) / 2
	val, err = evalWithCols(`s.replace("", repl)`, map[string]string{
		"s":    "é",
		"repl": strings.Repeat("y", exactRepl),
	})
	if err != nil {
		t.Fatalf("UTF-8 empty-old replace at exact limit failed: %v", err)
	}
	if len(val.AsString()) != maxStringResultBytes {
		t.Errorf("len = %d, want %d", len(val.AsString()), maxStringResultBytes)
	}

	if _, err := evalWithCols(`s.replace("", repl)`, map[string]string{
		"s":    "é",
		"repl": strings.Repeat("y", exactRepl+1),
	}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("UTF-8 empty-old replace over limit: err = %v, want maximum length error", err)
	}

	// Shrinking replacement on a pre-existing string larger than maxStringResultBytes still succeeds,
	// while growing it further is rejected.
	large := strings.Repeat("ab", maxStringResultBytes)
	val, err = evalWithCols(`replace(s, "ab", "x")`, map[string]string{"s": large})
	if err != nil {
		t.Fatalf("shrinking replace on large column failed: %v", err)
	}
	if len(val.AsString()) != maxStringResultBytes {
		t.Errorf("shrinking replace len = %d, want %d", len(val.AsString()), maxStringResultBytes)
	}
	if _, err := evalWithCols(`s.replace("ab", "xyz")`, map[string]string{"s": large}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("growing replace on large column: err = %v, want maximum length error", err)
	}
}

func TestReplaceAllLimitHelper(t *testing.T) {
	for _, tt := range []struct {
		s, old, new string
		maxLen      int
		want        string
		wantErr     bool
	}{
		{"héllo", "", "-", 12, "-h-é-l-l-o-", false}, // 6 bytes, 5 runes: 6 insertion points
		{"héllo", "", "-", 11, "", true},
		{"aaa", "a", "bb", 6, "bbbbbb", false},
		{"aaa", "a", "bb", 5, "", true},
		{"abab", "ab", "", 0, "", false}, // shrinking is always allowed
		{"abc", "x", "yyyy", 3, "abc", false},
		{strings.Repeat("a", 10), "a", "bb", math.MaxInt, strings.Repeat("bb", 10), false}, // no overflow
	} {
		got, err := replaceAllLimit(tt.s, tt.old, tt.new, tt.maxLen)
		if (err != nil) != tt.wantErr || got != tt.want {
			t.Errorf("replaceAllLimit(%q, %q, %q, %d) = %q, %v; want %q, err=%v",
				tt.s, tt.old, tt.new, tt.maxLen, got, err, tt.want, tt.wantErr)
		}
	}
}

func TestStringConcatLimits(t *testing.T) {
	evalWithCols := func(src string, cols map[string]string) (Value, error) {
		compiled, err := Compile(src)
		if err != nil {
			t.Fatalf("compile %s: %v", src, err)
		}
		return compiled.Bind(func(colName string, _ uint32) (Value, error) {
			return NewString(cols[colName]), nil
		}).Eval(0)
	}

	half := strings.Repeat("a", maxStringResultBytes/2)

	// + at exact limit succeeds; +1 byte fails.
	val, err := evalWithCols(`a + b`, map[string]string{"a": half, "b": half})
	if err != nil {
		t.Fatalf("a + b at exact limit failed: %v", err)
	}
	if len(val.AsString()) != maxStringResultBytes {
		t.Errorf("len = %d, want %d", len(val.AsString()), maxStringResultBytes)
	}
	if _, err := evalWithCols(`a + b + "x"`, map[string]string{"a": half, "b": half}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("a + b + \"x\" over limit: err = %v, want maximum length error", err)
	}

	// concat() at exact limit succeeds; +1 byte fails.
	val, err = evalWithCols(`concat(a, b)`, map[string]string{"a": half, "b": half})
	if err != nil {
		t.Fatalf("concat at exact limit failed: %v", err)
	}
	if len(val.AsString()) != maxStringResultBytes {
		t.Errorf("len = %d, want %d", len(val.AsString()), maxStringResultBytes)
	}
	if _, err := evalWithCols(`concat(a, b, "x")`, map[string]string{"a": half, "b": half}); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("concat over limit: err = %v, want maximum length error", err)
	}
}

func TestParserLimits(t *testing.T) {
	// 1. Expression length limit (both Compile and direct Parser.Parse).
	atMaxLen := `"` + strings.Repeat("a", maxExprLength-2) + `"`
	if len(atMaxLen) != maxExprLength {
		t.Fatalf("setup: len = %d, want %d", len(atMaxLen), maxExprLength)
	}
	if _, err := Compile(atMaxLen); err != nil {
		t.Fatalf("expression at maxExprLength failed: %v", err)
	}
	overMaxLen := `"` + strings.Repeat("a", maxExprLength-1) + `"`
	if _, err := Compile(overMaxLen); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("Compile over maxExprLength: err = %v, want maximum length error", err)
	}
	if _, err := NewParser(overMaxLen).Parse(); err == nil || !strings.Contains(err.Error(), "maximum length") {
		t.Errorf("Parser.Parse over maxExprLength: err = %v, want maximum length error", err)
	}

	// 2. Nesting depth limit across all recursive parser entry points.
	depthCases := []struct {
		name  string
		build func(n int) string
	}{
		{
			name: "parentheses",
			build: func(n int) string {
				return strings.Repeat("(", n) + "1" + strings.Repeat(")", n)
			},
		},
		{
			name: "nested_calls",
			build: func(n int) string {
				return strings.Repeat("abs(", n) + "1" + strings.Repeat(")", n)
			},
		},
		{
			name: "unary_not",
			build: func(n int) string {
				return strings.Repeat("not ", n) + "1"
			},
		},
		{
			name: "unary_minus",
			build: func(n int) string {
				return strings.Repeat("-", n) + "1"
			},
		},
		{
			name: "right_assoc_power",
			build: func(n int) string {
				return "1" + strings.Repeat("**1", n)
			},
		},
	}

	for _, tc := range depthCases {
		t.Run("depth_"+tc.name, func(t *testing.T) {
			if _, err := Compile(tc.build(maxExprDepth)); err != nil {
				t.Fatalf("depth %d failed: %v", maxExprDepth, err)
			}
			if _, err := Compile(tc.build(maxExprDepth + 1)); err == nil || !strings.Contains(err.Error(), "maximum nesting depth") {
				t.Errorf("depth %d: err = %v, want maximum nesting depth error", maxExprDepth+1, err)
			}
		})
	}

	// 3. AST node count limit (flat additions, chained methods, many call args).
	// Each "+1" adds 2 AST nodes (IntLit + BinaryOp), starting from 1 IntLit.
	maxAdds := (maxExprNodes - 1) / 2
	atMaxNodes := "1" + strings.Repeat("+1", maxAdds)
	if _, err := Compile(atMaxNodes); err != nil {
		t.Fatalf("flat additions at %d nodes failed: %v", 1+2*maxAdds, err)
	}
	overMaxNodes := "1" + strings.Repeat("+1", maxAdds+1)
	if _, err := Compile(overMaxNodes); err == nil || !strings.Contains(err.Error(), "maximum node count") {
		t.Errorf("flat additions over maxExprNodes: err = %v, want maximum node count error", err)
	}

	// Chained method calls ("a".lower().lower()...).
	tooManyMethods := `"a"` + strings.Repeat(".lower()", maxExprNodes/2)
	if _, err := Compile(tooManyMethods); err == nil || !strings.Contains(err.Error(), "maximum node count") {
		t.Errorf("excessive chained methods: err = %v, want maximum node count error", err)
	}

	// Excessive flat argument list.
	manyArgs := "concat(" + strings.TrimSuffix(strings.Repeat("1,", maxExprNodes), ",") + ")"
	if _, err := Compile(manyArgs); err == nil || !strings.Contains(err.Error(), "maximum node count") {
		t.Errorf("excessive argument list: err = %v, want maximum node count error", err)
	}
}
