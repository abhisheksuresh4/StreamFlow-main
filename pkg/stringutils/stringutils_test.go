// pkg/stringutils/stringutils_test.go
package stringutils

import (
	"reflect"
	"testing"
)

func TestTokenize(t *testing.T) {
	got := Tokenize("Hello, World! 123 test.")
	want := []string{"Hello", "World", "123", "test"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Tokenize = %v, want %v", got, want)
	}
}

func TestSplitAndTrim(t *testing.T) {
	got := SplitAndTrim(" a , b , c ", ",")
	want := []string{"a", "b", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("SplitAndTrim = %v, want %v", got, want)
	}
}

func TestToSnakeCase(t *testing.T) {
	tests := []struct{ in, want string }{
		{"CamelCase", "camel_case"},
		{"StreamID", "stream_i_d"},
		{"hello", "hello"},
	}
	for _, tt := range tests {
		if got := ToSnakeCase(tt.in); got != tt.want {
			t.Errorf("ToSnakeCase(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestToCamelCase(t *testing.T) {
	tests := []struct{ in, want string }{
		{"hello_world", "HelloWorld"},
		{"my-var", "MyVar"},
		{"one", "One"},
	}
	for _, tt := range tests {
		if got := ToCamelCase(tt.in); got != tt.want {
			t.Errorf("ToCamelCase(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestToKebabCase(t *testing.T) {
	if got := ToKebabCase("CamelCase"); got != "camel-case" {
		t.Errorf("ToKebabCase = %q", got)
	}
}

func TestPadLeft(t *testing.T) {
	if got := PadLeft("42", 5, '0'); got != "00042" {
		t.Errorf("PadLeft = %q", got)
	}
}

func TestPadRight(t *testing.T) {
	if got := PadRight("hi", 5, '.'); got != "hi..." {
		t.Errorf("PadRight = %q", got)
	}
}

func TestCenter(t *testing.T) {
	if got := Center("hi", 6, '-'); got != "--hi--" {
		t.Errorf("Center = %q", got)
	}
}

func TestMaskLeft(t *testing.T) {
	if got := MaskLeft("1234567890", 4, '*'); got != "******7890" {
		t.Errorf("MaskLeft = %q", got)
	}
}

func TestTruncate(t *testing.T) {
	if got := Truncate("Hello World", 8, "..."); got != "Hello..." {
		t.Errorf("Truncate = %q", got)
	}
	if got := Truncate("Hi", 10, "..."); got != "Hi" {
		t.Errorf("Truncate short = %q", got)
	}
}

func TestSlugify(t *testing.T) {
	if got := Slugify("Hello World! Test 123"); got != "hello-world-test-123" {
		t.Errorf("Slugify = %q", got)
	}
}

func TestRemoveWhitespace(t *testing.T) {
	if got := RemoveWhitespace("a b\tc\nd"); got != "abcd" {
		t.Errorf("RemoveWhitespace = %q", got)
	}
}

func TestWordCount(t *testing.T) {
	if got := WordCount("hello world foo"); got != 3 {
		t.Errorf("WordCount = %d", got)
	}
}

func TestIsPalindrome(t *testing.T) {
	if !IsPalindrome("A man, a plan, a canal: Panama") {
		t.Error("expected palindrome")
	}
	if IsPalindrome("hello") {
		t.Error("expected not palindrome")
	}
}

func TestReverse(t *testing.T) {
	if got := Reverse("abcd"); got != "dcba" {
		t.Errorf("Reverse = %q", got)
	}
}

func TestExtractEmails(t *testing.T) {
	got := ExtractEmails("contact user@example.com or admin@test.org")
	want := []string{"user@example.com", "admin@test.org"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ExtractEmails = %v, want %v", got, want)
	}
}

func TestExtractURLs(t *testing.T) {
	got := ExtractURLs("visit https://example.com and http://test.org/path")
	if len(got) != 2 {
		t.Errorf("ExtractURLs got %d, want 2", len(got))
	}
}

func TestCountSubstring(t *testing.T) {
	if got := CountSubstring("abcabcabc", "abc"); got != 3 {
		t.Errorf("CountSubstring = %d", got)
	}
}

func TestCharFrequency(t *testing.T) {
	freq := CharFrequency("aab")
	if freq['a'] != 2 || freq['b'] != 1 {
		t.Errorf("CharFrequency = %v", freq)
	}
}
