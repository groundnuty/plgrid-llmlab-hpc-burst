package fakeslurm

// New. The commands of the staging inventory (HBEP-4, Core operations, ListStaged and RemoveStaged): find with a
// fixed set of options, du -sk, flock -w, and sh -c, over the platform's file system.

import (
	"fmt"
	"path"
	"strconv"
	"strings"
)

// find is "find <path> [-mindepth N] [-maxdepth N] [-type d|f] [-printf FORMAT]": the entries below path, in sorted
// order, path itself at depth 0. FORMAT takes %y (d or f), %s (the size in bytes), %T@ (the modification time in
// seconds since the epoch, with a fraction, as GNU find prints it), %P (the path relative to the starting point),
// %f (the base name), %p (the path as named) and the escapes \n and \t. With no -printf it prints each path and a
// newline. A missing path is "No such file or directory", exit 1.
func (sh *shell) find(args []string) int {
	if len(args) < 1 || strings.HasPrefix(args[0], "-") {
		return sh.fail(2, "find: the fake supports only: find <path> [-mindepth N] [-maxdepth N] [-type d|f] [-printf FORMAT]")
	}
	start, rest := args[0], args[1:]
	minDepth, maxDepth, typ, format := 0, -1, "", "%p\\n"
	var notName string
	var exec []string // "-exec rm -rf {} +": the entries found are removed instead of printed
	for len(rest) > 0 {
		if len(rest) < 2 {
			return sh.fail(2, "find: the fake supports only: find <path> [-mindepth N] [-maxdepth N] [-type d|f] [-printf FORMAT]")
		}
		switch rest[0] {
		case "-mindepth", "-maxdepth":
			n, err := strconv.Atoi(rest[1])
			if err != nil || n < 0 {
				return sh.fail(1, "find: invalid argument `%s' to `%s'", rest[1], rest[0])
			}
			if rest[0] == "-mindepth" {
				minDepth = n
			} else {
				maxDepth = n
			}
		case "-type":
			if rest[1] != "d" && rest[1] != "f" {
				return sh.fail(2, "find: the fake supports only: -type d|f")
			}
			typ = rest[1]
		case "-printf":
			format = rest[1]
		case "!":
			if len(rest) < 3 || rest[1] != "-name" {
				return sh.fail(2, "find: the fake supports only: ! -name NAME")
			}
			notName, rest = rest[2], rest[1:]
		case "-exec":
			if len(rest) < 5 || rest[1] != "rm" || rest[2] != "-rf" || rest[3] != "{}" || rest[4] != "+" {
				return sh.fail(2, "find: the fake supports only: -exec rm -rf {} +")
			}
			exec, rest = rest[1:4], rest[3:]
		default:
			return sh.fail(2, "find: the fake supports only: find <path> [-mindepth N] [-maxdepth N] [-type d|f] [-printf FORMAT]")
		}
		rest = rest[2:]
	}
	root := sh.path(start)
	fsys := sh.p.fs
	if _, ok := fsys.entry(root); !ok {
		return sh.fail(1, "find: '%s': No such file or directory", start)
	}
	var matched []string
	var walk func(p, rel string, depth int)
	walk = func(p, rel string, depth int) {
		e, ok := fsys.entry(p)
		if !ok {
			return
		}
		if depth >= minDepth && (typ == "" || (typ == "d") == e.dir) && (notName == "" || path.Base(p) != notName) {
			named := start
			if rel != "" {
				named = strings.TrimSuffix(start, "/") + "/" + rel
			}
			if exec != nil {
				matched = append(matched, p)
				return // removed, so not descended into
			}
			sh.out("%s", findFormat(format, e, rel, path.Base(p), named))
		}
		if e.dir && (maxDepth < 0 || depth < maxDepth) {
			for _, c := range fsys.children(p) {
				r := c
				if rel != "" {
					r = rel + "/" + c
				}
				walk(p+"/"+c, r, depth+1)
			}
		}
	}
	walk(root, "", 0)
	code := 0
	for _, p := range matched {
		if err := fsys.removeTree(p); err != nil {
			code = sh.fail(1, "rm: cannot remove '%s': %v", p, err)
		}
	}
	return code
}

func findFormat(format string, e fsEntry, rel, base, named string) string {
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		c := format[i]
		switch {
		case c == '\\' && i+1 < len(format):
			i++
			switch format[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			default:
				b.WriteByte('\\')
				b.WriteByte(format[i])
			}
		case c == '%' && i+1 < len(format):
			i++
			switch format[i] {
			case 'y':
				if e.dir {
					b.WriteByte('d')
				} else {
					b.WriteByte('f')
				}
			case 's':
				size := e.size
				if e.dir {
					size = 4096
				}
				b.WriteString(strconv.FormatInt(size, 10))
			case 'P':
				b.WriteString(rel)
			case 'f':
				b.WriteString(base)
			case 'p':
				b.WriteString(named)
			case 'T':
				if i+1 < len(format) && format[i+1] == '@' {
					i++
					fmt.Fprintf(&b, "%d.%010d", e.mtime.Unix(), e.mtime.Nanosecond()*10)
				}
			case '%':
				b.WriteByte('%')
			}
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// du is "du -sk <path>...": each path's disk use in KiB (each file's size rounded up to a KiB, and 4 for each
// directory), a tab and the path as named, one line each. A missing path is "No such file or directory", and the
// exit is 1 when one was missing; the others are still printed.
func (sh *shell) du(args []string) int {
	if len(args) < 2 || args[0] != "-sk" {
		return sh.fail(2, "du: the fake supports only: du -sk <path>...")
	}
	code := 0
	fsys := sh.p.fs
	for _, a := range args[1:] {
		p := sh.path(a)
		if _, ok := fsys.entry(p); !ok {
			code = sh.fail(1, "du: cannot access '%s': No such file or directory", a)
			continue
		}
		var kib int64
		var walk func(q string)
		walk = func(q string) {
			e, ok := fsys.entry(q)
			if !ok {
				return
			}
			if !e.dir {
				kib += (e.size + 1023) / 1024
				return
			}
			kib += 4
			for _, c := range fsys.children(q) {
				walk(q + "/" + c)
			}
		}
		walk(p)
		sh.out("%d\t%s\n", kib, a)
	}
	return code
}

// flock is "flock [-E CODE] -w SECONDS <file> <command> [args...]": it creates the lock file when it is missing,
// as flock(1) does, and runs the command with the lock taken. A lock another holder has (Platform.HoldLock) is a
// wait that runs out: the exit is CODE, 1 by default. Where flock is unsupported (SetFlockUnsupported), it fails
// at once as util-linux flock does: ENOSYS exit 65, ENOLCK exit 71; a lock file it can't open, exit 66. It runs
// nothing then. In run mode it takes no real lock: a stand-in runs no agent beside a prune.
func (sh *shell) flock(args []string) int {
	code := 1
	if len(args) >= 2 && args[0] == "-E" {
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 || n > 255 {
			return sh.fail(64, "flock: invalid exit code: '%s'", args[1])
		}
		code, args = n, args[2:]
	}
	if len(args) < 4 || args[0] != "-w" {
		return sh.fail(2, "flock: the fake supports only: flock [-E CODE] -w SECONDS <file> <command> [args...]")
	}
	if _, err := strconv.ParseFloat(args[1], 64); err != nil {
		return sh.fail(64, "flock: invalid timeout value: '%s'", args[1])
	}
	name := sh.path(args[2])
	fsys := sh.p.fs
	if !fsys.isFile(name) {
		if fsys.isDir(name) || !fsys.isDir(path.Dir(name)) {
			return sh.fail(66, "flock: cannot open lock file %s: No such file or directory", args[2]) // EX_NOINPUT
		}
		if err := fsys.write(name, nil, sh.fileMode(), sh.s.user); err != nil {
			return sh.fail(66, "flock: cannot open lock file %s: %v", args[2], err)
		}
	}
	switch sh.p.flockUnsupported {
	case FlockENOSYS:
		return sh.fail(65, "flock: %s: Function not implemented", args[2]) // EX_DATAERR, as util-linux
	case FlockENOLCK:
		return sh.fail(71, "flock: %s: No locks available", args[2]) // EX_OSERR
	}
	if sh.p.locks[name] {
		return code
	}
	return sh.runWords(args[3:])
}

// shC is "sh -c '<line>'": the line, in the fake's grammar with "||" too, run in this shell left to right as sh
// does: a command after "&&" runs when the last status is 0, one after "||" when it is not, and "exit N" ends the
// line with N.
func (sh *shell) shC(args []string) int {
	if len(args) != 2 || args[0] != "-c" {
		return sh.fail(2, "sh: the fake supports only: sh -c '<line>'")
	}
	cmds, err := parseShLine(args[1])
	if err != nil {
		return sh.fail(2, "sh: %v", err)
	}
	code := 0
	for i, c := range cmds {
		if i > 0 && (c.or == (code == 0)) {
			continue // "&&" after a failure, or "||" after a success
		}
		code = sh.run(c)
		if sh.runErr != nil || sh.exited {
			sh.exited = false
			return code
		}
	}
	return code
}

// exit is "exit N": it ends the line sh -c runs with N.
func (sh *shell) exit(args []string) int {
	if len(args) != 1 {
		return sh.fail(2, "exit: the fake supports only: exit N")
	}
	n, err := strconv.Atoi(args[0])
	if err != nil || n < 0 || n > 255 {
		return sh.fail(2, "exit: %s: numeric argument required", args[0])
	}
	sh.exited = true
	return n
}

// runWords runs a command given as words, as flock runs its command.
func (sh *shell) runWords(words []string) int {
	return sh.run(simpleCmd{words: words})
}

// expandWords runs each command substitution a word holds ("$(...)" in double quotes, as the tokenizer marked it):
// its line, in this shell's file system and session, with its standard output, less trailing newlines, in its place.
// Its standard error is the shell's; its exit is not.
func (sh *shell) expandWords(words []string) []string {
	out := words
	for i, w := range words {
		if !strings.ContainsRune(w, substOpen) {
			continue
		}
		if &out[0] == &words[0] {
			out = append([]string(nil), words...)
		}
		var b strings.Builder
		for {
			open := strings.IndexRune(w, substOpen)
			if open < 0 {
				b.WriteString(w)
				break
			}
			end := strings.IndexRune(w[open:], substClose)
			if end < 0 {
				b.WriteString(w)
				break
			}
			b.WriteString(w[:open])
			b.WriteString(strings.TrimRight(sh.substitute(w[open+1:open+end]), "\n"))
			w = w[open+end+1:]
		}
		out[i] = b.String()
	}
	return out
}

// substitute runs a substitution's line in a shell of its own that shares this one's platform and session, and
// returns its standard output.
func (sh *shell) substitute(line string) string {
	sub := &shell{p: sh.p, s: sh.s, ctx: sh.ctx, timeout: sh.timeout, now: sh.now, umask: sh.umask}
	cmds, err := parseLine(line)
	if err != nil {
		sh.fail(2, "bash: command substitution: %v", err)
		return ""
	}
	for _, c := range cmds {
		if sub.run(c) != 0 || sub.runErr != nil {
			break
		}
	}
	sh.stderr.Write(sub.stderr.Bytes())
	return sub.stdout.String()
}
