// pkg/stringutils/stringutils.go
package stringutils

import (
	"regexp"
	"strings"
	"unicode"
)

// ============================================================================
// Tokenisation & Splitting
// ============================================================================

// Tokenize splits text into word tokens, stripping punctuation.
func Tokenize(text string) []string {
	re := regexp.MustCompile(`[A-Za-z0-9]+`)
	return re.FindAllString(text, -1)
}

// SplitAndTrim splits s by sep and trims whitespace from each part.
func SplitAndTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}

// ============================================================================
// Case Conversion
// ============================================================================

// ToSnakeCase converts a CamelCase or mixed-case string to snake_case.
func ToSnakeCase(s string) string {
	var result strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) {
			if i > 0 {
				result.WriteByte('_')
			}
			result.WriteRune(unicode.ToLower(r))
		} else {
			result.WriteRune(r)
		}
	}
	return result.String()
}

// ToCamelCase converts a snake_case or kebab-case string to CamelCase.
func ToCamelCase(s string) string {
	parts := strings.FieldsFunc(s, func(r rune) bool {
		return r == '_' || r == '-' || r == ' '
	})
	var b strings.Builder
	for _, p := range parts {
		if len(p) > 0 {
			b.WriteRune(unicode.ToUpper(rune(p[0])))
			b.WriteString(p[1:])
		}
	}
	return b.String()
}

// ToKebabCase converts a string to kebab-case.
func ToKebabCase(s string) string {
	return strings.ReplaceAll(ToSnakeCase(s), "_", "-")
}

// ============================================================================
// Padding & Alignment
// ============================================================================

// PadLeft pads s on the left with padChar to reach width.
func PadLeft(s string, width int, padChar rune) string {
	if len(s) >= width {
		return s
	}
	return strings.Repeat(string(padChar), width-len(s)) + s
}

// PadRight pads s on the right with padChar to reach width.
func PadRight(s string, width int, padChar rune) string {
	if len(s) >= width {
		return s
	}
	return s + strings.Repeat(string(padChar), width-len(s))
}

// Center centres s within width, padding both sides with padChar.
func Center(s string, width int, padChar rune) string {
	if len(s) >= width {
		return s
	}
	total := width - len(s)
	left := total / 2
	right := total - left
	return strings.Repeat(string(padChar), left) + s + strings.Repeat(string(padChar), right)
}

// ============================================================================
// Masking & Truncation
// ============================================================================

// MaskLeft replaces all but the last visibleCount characters with maskChar.
func MaskLeft(s string, visibleCount int, maskChar rune) string {
	runes := []rune(s)
	if visibleCount >= len(runes) {
		return s
	}
	masked := make([]rune, len(runes))
	boundary := len(runes) - visibleCount
	for i := range masked {
		if i < boundary {
			masked[i] = maskChar
		} else {
			masked[i] = runes[i]
		}
	}
	return string(masked)
}

// Truncate truncates s to maxLen and appends suffix if trimmed.
func Truncate(s string, maxLen int, suffix string) string {
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= len(suffix) {
		return suffix[:maxLen]
	}
	return s[:maxLen-len(suffix)] + suffix
}

// ============================================================================
// Slug / Sanitisation
// ============================================================================

// Slugify converts a string to a URL-safe slug.
func Slugify(s string) string {
	s = strings.ToLower(s)
	re := regexp.MustCompile(`[^a-z0-9]+`)
	s = re.ReplaceAllString(s, "-")
	return strings.Trim(s, "-")
}

// RemoveWhitespace strips all whitespace from s.
func RemoveWhitespace(s string) string {
	var b strings.Builder
	for _, r := range s {
		if !unicode.IsSpace(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// ============================================================================
// Analysis
// ============================================================================

// WordCount returns the number of words in s.
func WordCount(s string) int {
	return len(strings.Fields(s))
}

// CharFrequency returns a map of character frequencies in s.
func CharFrequency(s string) map[rune]int {
	freq := make(map[rune]int)
	for _, r := range s {
		freq[r]++
	}
	return freq
}

// IsPalindrome checks whether s reads the same forwards and backwards
// (case-insensitive, ignoring non-alphanumeric characters).
func IsPalindrome(s string) bool {
	var clean []rune
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			clean = append(clean, r)
		}
	}
	for i, j := 0, len(clean)-1; i < j; i, j = i+1, j-1 {
		if clean[i] != clean[j] {
			return false
		}
	}
	return true
}

// Reverse returns s reversed at the rune level.
func Reverse(s string) string {
	runes := []rune(s)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes)
}

// ============================================================================
// Pattern Extraction
// ============================================================================

// ExtractEmails returns all e-mail addresses found in text.
func ExtractEmails(text string) []string {
	re := regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	return re.FindAllString(text, -1)
}

// ExtractURLs returns all HTTP/HTTPS URLs found in text.
func ExtractURLs(text string) []string {
	re := regexp.MustCompile(`https?://[^\s"'<>]+`)
	return re.FindAllString(text, -1)
}

// CountSubstring returns the number of non-overlapping occurrences of substr in s.
func CountSubstring(s, substr string) int {
	return strings.Count(s, substr)
}
