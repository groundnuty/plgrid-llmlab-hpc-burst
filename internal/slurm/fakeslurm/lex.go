package fakeslurm

// New. The reader of the command grammar in doc.go: a quote-aware tokenizer
// and a parser for "simple && simple" lines with one "cat > file" redirection.

import (
	"fmt"
	"strings"
)

type tokKind int

const (
	tokWord tokKind = iota
	tokAnd
	tokOr // "||", only in a line sh -c runs (parseShLine)
	tokRedirect
)

type token struct {
	kind tokKind
	text string
}

// simpleCmd is one simple command. For "cat > f", words is ["cat"] and
// redirect is f.
type simpleCmd struct {
	words      []string
	redirect   string
	redirected bool
	// or says the operator before this command is "||" (a line sh -c runs); else it is "&&", or it is the first.
	or bool
}

// callWords are the words as the call log shows them: the redirection is part
// of the command.
func (c simpleCmd) callWords() []string {
	w := append([]string(nil), c.words...)
	if c.redirected {
		w = append(w, ">", c.redirect)
	}
	return w
}

// isPlain reports whether c may appear in a word outside single quotes: the
// plain set of slurm.shellWord.
func isPlain(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	}
	return strings.IndexByte("._:=,/@%+-!", c) >= 0 // "!": test ! -e <path>, an argument, never at a command's start here
}

// opEnds reports whether an operator that ends just before index i is a whole
// word: followed by a space or the end of the line.
func opEnds(line string, i int) bool { return i >= len(line) || line[i] == ' ' }

// tokenize splits a line into words and the operators "&&" and ">". An
// operator counts only when it stands alone and is not quoted.
func tokenize(line string) ([]token, error) { return tokenizeOpts(line, false) }

// tokenizeOpts is tokenize, with "||" an operator when allowOr is set.
func tokenizeOpts(line string, allowOr bool) ([]token, error) {
	var toks []token
	var cur strings.Builder
	inWord, inQuote := false, false
	flush := func() {
		if inWord {
			toks = append(toks, token{kind: tokWord, text: cur.String()})
			cur.Reset()
			inWord = false
		}
	}
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case inQuote:
			if c == '\'' {
				inQuote = false
			} else {
				cur.WriteByte(c)
			}
		case c == '\'':
			inQuote, inWord = true, true
		case c == '"':
			// A double-quoted part: its characters as they are, and a command substitution "$(...)" kept as a
			// marked part that the shell runs when the command runs (expandWords). The staging prune compares an
			// item's time under its lock with it (HBEP-4, RemoveStaged).
			end, err := doubleQuoted(line, i+1, &cur)
			if err != nil {
				return nil, err
			}
			i, inWord = end, true
		case c == ' ':
			flush()
		case isPlain(c):
			cur.WriteByte(c)
			inWord = true
		case c == '&' && !inWord && strings.HasPrefix(line[i:], "&&") && opEnds(line, i+2):
			toks = append(toks, token{kind: tokAnd})
			i++
		case c == '|' && allowOr && !inWord && strings.HasPrefix(line[i:], "||") && opEnds(line, i+2):
			toks = append(toks, token{kind: tokOr})
			i++
		case c == '>' && !inWord && opEnds(line, i+1):
			toks = append(toks, token{kind: tokRedirect})
		default:
			return nil, fmt.Errorf("syntax error near unexpected token `%c'", c)
		}
	}
	if inQuote {
		return nil, fmt.Errorf("unexpected EOF while looking for matching `''")
	}
	flush()
	return toks, nil
}

// substOpen and substClose mark a command substitution inside a word, as the tokenizer keeps it.
const (
	substOpen  = '\x01'
	substClose = '\x02'
)

// doubleQuoted reads a double-quoted part from line[i:], up to its closing quote, into cur: plain characters as they
// are, and "$(...)" (its parentheses balanced, single quotes in it kept) between substOpen and substClose. It returns
// the index of the closing quote.
func doubleQuoted(line string, i int, cur *strings.Builder) (int, error) {
	for ; i < len(line); i++ {
		c := line[i]
		switch {
		case c == '"':
			return i, nil
		case c == '$' && i+1 < len(line) && line[i+1] == '(':
			depth, j, inSingle := 1, i+2, false
			for ; j < len(line) && depth > 0; j++ {
				switch {
				case inSingle:
					inSingle = line[j] != '\''
				case line[j] == '\'':
					inSingle = true
				case line[j] == '(':
					depth++
				case line[j] == ')':
					depth--
				}
			}
			if depth != 0 {
				return 0, fmt.Errorf("unexpected EOF while looking for matching `)'")
			}
			cur.WriteByte(substOpen)
			cur.WriteString(line[i+2 : j-1])
			cur.WriteByte(substClose)
			i = j - 1
		case c == '$' || c == '`' || c == '\\':
			return 0, fmt.Errorf("the fake supports only plain characters and $(...) in double quotes, not `%c'", c)
		default:
			cur.WriteByte(c)
		}
	}
	return 0, fmt.Errorf("unexpected EOF while looking for matching `\"'")
}

// parseLine reads a line into simple commands. An empty line is no commands.
func parseLine(line string) ([]simpleCmd, error) { return parseLineOpts(line, false) }

// parseShLine reads a line sh -c runs: parseLine's grammar and "||", each command marked with the operator before it.
func parseShLine(line string) ([]simpleCmd, error) { return parseLineOpts(line, true) }

func parseLineOpts(line string, allowOr bool) ([]simpleCmd, error) {
	toks, err := tokenizeOpts(line, allowOr)
	if err != nil {
		return nil, err
	}
	var cmds []simpleCmd
	var cur simpleCmd
	finish := func() error {
		if len(cur.words) == 0 {
			return fmt.Errorf("syntax error near unexpected token `&&'")
		}
		cmds = append(cmds, cur)
		cur = simpleCmd{}
		return nil
	}
	for i := 0; i < len(toks); i++ {
		switch t := toks[i]; t.kind {
		case tokWord:
			if cur.redirected {
				return nil, fmt.Errorf("syntax error: a word after the redirection target")
			}
			cur.words = append(cur.words, t.text)
		case tokRedirect:
			if i+1 >= len(toks) || toks[i+1].kind != tokWord || cur.redirected {
				return nil, fmt.Errorf("syntax error near unexpected token `>'")
			}
			cur.redirect, cur.redirected = toks[i+1].text, true
			i++
		case tokAnd, tokOr:
			if err := finish(); err != nil {
				return nil, err
			}
			cur.or = t.kind == tokOr
		}
	}
	if len(toks) == 0 {
		return nil, nil
	}
	if err := finish(); err != nil {
		return nil, fmt.Errorf("syntax error: the line ends after `&&' or `>'")
	}
	return cmds, nil
}
