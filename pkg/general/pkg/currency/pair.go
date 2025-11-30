package currency

import (
	"encoding/json"
	"fmt"
	"strings"
)

// NewWithDelimiter splits the given symbol at a delimiter, then returns a Pair
func NewWithDelimiter(symbol, delimiter string) (Pair, error) {
	if !strings.Contains(symbol, delimiter) {
		return Pair{}, fmt.Errorf("delimiter: [%s] not found in currencypair string", delimiter)
	}

	result := strings.Split(symbol, delimiter)
	if len(result) < 2 {
		return Pair{}, fmt.Errorf("supplied pair: [%s] cannot be split with %s", symbol, delimiter)
	}

	if len(result) > 2 {
		result[1] = strings.Join(result[1:], delimiter)
	}

	return Pair{
		Symbol:    symbol,
		Delimiter: delimiter,
		Base:      result[0],
		Quote:     result[1],
	}, nil
}

// NewWithBaseAndQuote returns a Pair without delimiter
func NewWithBaseAndQuote(base, quote string) (Pair, error) {
	if strings.Contains(base, " ") {
		return Pair{}, fmt.Errorf("cannot create pair, invalid base currency string [%s]", base)
	}

	if strings.Contains(quote, " ") {
		return Pair{}, fmt.Errorf("cannot create pair, invalid quote currency string [%s]", quote)
	}

	return Pair{Base: base, Quote: quote}, nil
}

// NewWithSymbolString constructs Pair based on given symbol string, with or without delimiters
func NewWithSymbolString(symbol string) (Pair, error) {
	for x := range delimiters {
		if strings.Contains(symbol, delimiters[x]) {
			return NewWithDelimiter(symbol, delimiters[x])
		}
	}

	if len(symbol) < 3 {
		return Pair{}, fmt.Errorf("cannot create pair from %s string", symbol)
	}

	return NewWithBaseAndQuote(symbol[0:3], symbol[3:])
}

// FormatToString formats the given pair as a string
func (f *PairFormat) FormatToString(pair Pair) string {
	return pair.Format(f.Delimiter, f.Uppercase).String()
}

// Format changes the currency based on user preferences overriding the default
// String() display
func (p Pair) Format(delimiter string, uppercase bool) Pair {
	newP := Pair{Base: p.Base, Quote: p.Quote, Delimiter: delimiter}
	if uppercase {
		return newP.Upper()
	}
	return newP.Lower()
}

// Raw returns a simple symbol with no delimiter
func (p Pair) Raw() string {
	return p.Base + p.Quote
}

// String returns a currency pair string
func (p Pair) String() string {
	return p.Base + p.Delimiter + p.Quote
}

// Lower converts the pair object to lowercase
func (p Pair) Lower() Pair {
	return Pair{
		Delimiter: p.Delimiter,
		Base:      strings.ToLower(p.Base),
		Quote:     strings.ToLower(p.Quote),
	}
}

// Upper converts the pair object to uppercase
func (p Pair) Upper() Pair {
	return Pair{
		Delimiter: p.Delimiter,
		Base:      strings.ToUpper(p.Base),
		Quote:     strings.ToUpper(p.Quote),
	}
}

// UnmarshalJSON conforms type to the unmarshaler interface
func (p *Pair) UnmarshalJSON(d []byte) error {
	var pair string
	err := json.Unmarshal(d, &pair)
	if err != nil {
		return err
	}

	newPair, err := NewWithSymbolString(pair)
	if err != nil {
		return err
	}

	p.Base = newPair.Base
	p.Quote = newPair.Quote
	p.Delimiter = newPair.Delimiter
	return nil
}

func (p *Pair) IsEmpty() bool {
	if p.Base == "" || p.Quote == "" {
		return true
	}
	return false
}
