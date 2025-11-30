package currency

// Pair is type to hold symbols from different exchanges
type Pair struct {
	Delimiter string `json:"delimiter"`
	Symbol    string `json:"symbol"`
	Base      string `json:"base"`
	Quote     string `json:"quote"`
}

// Pairs is a list of Pair
type Pairs []Pair

// known delimiters
const (
	UnderscoredDelimiter  = "_"
	DashDelimiter         = "-"
	ForwardSlashDelimiter = "/"
	ColonDelimiter        = ":"
)

// list of delimiters
var delimiters = []string{
	UnderscoredDelimiter,
	DashDelimiter,
	ForwardSlashDelimiter,
	ColonDelimiter,
}

// PairFormat returns the pair format
type PairFormat struct {
	Uppercase bool   `json:"uppercase"`
	Delimiter string `json:"delimiter,omitempty"`
	Separator string `json:"separator,omitempty"`
	Index     string `json:"index,omitempty"`
}
