package protection

import (
	"fmt"
	"strings"
)

// Reveal is a set of personal-data categories a tool may return unmasked.
// The zero value masks every category. Credentials (passwords, tokens, keys,
// bearer values, JWTs, private keys) are never revealed.
type Reveal uint8

const (
	RevealEmail Reveal = 1 << iota
	RevealPhone
	RevealName
	RevealAddress
	RevealBirthDate
	RevealNationalID
	RevealPayment
)

// RevealCategories names every category accepted by ParseReveal.
var RevealCategories = map[string]Reveal{
	"email":       RevealEmail,
	"phone":       RevealPhone,
	"name":        RevealName,
	"address":     RevealAddress,
	"birth_date":  RevealBirthDate,
	"national_id": RevealNationalID,
	"payment":     RevealPayment,
}

// ParseReveal converts category names into a Reveal set.
func ParseReveal(names []string) (Reveal, error) {
	var r Reveal
	for _, name := range names {
		category, ok := RevealCategories[name]
		if !ok {
			return 0, fmt.Errorf("unknown reveal category %q (credentials can never be revealed)", name)
		}
		r |= category
	}
	return r, nil
}

// hiddenKey reports whether a JSON field with this name is masked under r.
func hiddenKey(key string, r Reveal) bool {
	category, ok := sensitive[strings.ToLower(strings.ReplaceAll(key, "-", "_"))]
	return ok && (category == 0 || r&category == 0)
}

// formattedOr accepts a document written with its punctuation, and a bare
// digit run only when check passes: an unpunctuated run is as likely to be an
// ID or a timestamp.
func formattedOr(check func(string) bool) func(string) bool {
	return func(match string) bool {
		return strings.ContainsAny(match, ".-/") || check(match)
	}
}

func digitsOf(match string) []int {
	digits := make([]int, 0, len(match))
	for _, c := range match {
		if c >= '0' && c <= '9' {
			digits = append(digits, int(c-'0'))
		}
	}
	return digits
}

// validCard accepts a card number: an issuer prefix (2-6) and a Luhn checksum.
func validCard(match string) bool {
	d := digitsOf(match)
	if d[0] < 2 || d[0] > 6 {
		return false
	}
	sum := 0
	for i := range d {
		v := d[len(d)-1-i]
		if i%2 == 1 {
			if v *= 2; v > 9 {
				v -= 9
			}
		}
		sum += v
	}
	return sum%10 == 0
}

// checkDigit is the mod-11 check digit shared by CPF and CNPJ.
func checkDigit(d []int, weights []int) int {
	sum := 0
	for i, w := range weights {
		sum += d[i] * w
	}
	if r := sum % 11; r >= 2 {
		return 11 - r
	}
	return 0
}

func validCPF(match string) bool {
	d := digitsOf(match)
	if strings.Count(match, string(match[0])) == len(match) {
		return false
	}
	return checkDigit(d, []int{10, 9, 8, 7, 6, 5, 4, 3, 2}) == d[9] && checkDigit(d, []int{11, 10, 9, 8, 7, 6, 5, 4, 3, 2}) == d[10]
}

func validCNPJ(match string) bool {
	d := digitsOf(match)
	return checkDigit(d, []int{5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2}) == d[12] && checkDigit(d, []int{6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2}) == d[13]
}
