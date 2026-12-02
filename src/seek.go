package main

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

const contextLines = 3
const maxResults = 2000

type line struct {
	number int
	text   string
	hit    bool
}
type result struct {
	path     string
	lines    []line
	at, hits int
	nameOnly bool
}
type report struct {
	results              []result
	files, hits, skipped int
	limited              bool
}

// Escape terminal control characters and tview markup before displaying files.
func safe(s string) string {
	return tview.Escape(strings.Map(func(r rune) rune {
		if r == '\t' {
			return r
		}
		if r < 32 || (r >= 127 && r <= 159) {
			return '�'
		}
		return r
	}, s))
}
func highlight(s string, re *regexp.Regexp, base string) string {
	var b strings.Builder
	last := 0
	for _, p := range re.FindAllStringIndex(s, -1) {
		b.WriteString(safe(s[last:p[0]]))
		b.WriteString("[black:yellow:b]")
		b.WriteString(safe(s[p[0]:p[1]]))
		b.WriteString(base)
		last = p[1]
	}
	b.WriteString(safe(s[last:]))
	return b.String()
}

// Scan a file incrementally, keeping only the preceding three lines and
// the current matching block. Adjacent or overlapping blocks are merged.
func scan(ctx context.Context, path, rel string, re *regexp.Regexp, emit func(result) bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 8192)
	sample, err := reader.Peek(8192)
	if err != nil && err != io.EOF && err != bufio.ErrBufferFull {
		return err
	}
	if bytes.IndexByte(sample, 0) >= 0 {
		return nil
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var before []line
	var block result
	end := 0
	found := false
	n := 0
	flush := func() bool {
		if block.at == 0 {
			return true
		}
		ok := emit(block)
		block = result{}
		return ok
	}
	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n++
		s := scanner.Text()
		if strings.IndexByte(s, 0) >= 0 {
			return nil
		}
		hit := re.MatchString(s)
		l := line{n, s, hit}
		if block.at != 0 && n > end+contextLines+1 {
			if !flush() {
				return context.Canceled
			}
		}
		if hit {
			found = true
			if block.at == 0 {
				block = result{path: rel, at: n}
			}
			last := 0
			if len(block.lines) > 0 {
				last = block.lines[len(block.lines)-1].number
			}
			for _, prev := range before {
				if prev.number > last {
					block.lines = append(block.lines, prev)
				}
			}
			block.hits += len(re.FindAllStringIndex(s, -1))
			end = n + contextLines
		}
		if block.at != 0 && n <= end {
			block.lines = append(block.lines, l)
		}
		// Bound very large contiguous matching blocks.
		if len(block.lines) >= 200 {
			if !flush() {
				return context.Canceled
			}
			end = 0
		}
		before = append(before, l)
		if len(before) > contextLines {
			before = before[1:]
		}
	}
	if !flush() {
		return context.Canceled
	}
	if !found && re.MatchString(filepath.Base(rel)) {
		emit(result{path: rel, at: 1, nameOnly: true, hits: 1})
	}
	return scanner.Err()
}

func search(ctx context.Context, root string, re *regexp.Regexp, publish func(report)) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan string, 32)
	output := make(chan result, 32)
	errors := make(chan struct{}, 32)
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for p := range jobs {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				rel = p
			}
			err = scan(ctx, p, rel, re, func(r result) bool {
				select {
				case output <- r:
					return true
				case <-ctx.Done():
					return false
				}
			})
			if err != nil && ctx.Err() == nil {
				select {
				case errors <- struct{}{}:
				case <-ctx.Done():
				}
			}
		}
	}
	for i := 0; i < min(runtime.NumCPU(), 8); i++ {
		wg.Add(1)
		go worker()
	}
	go func() {
		defer close(jobs)
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				select {
				case errors <- struct{}{}:
				case <-ctx.Done():
				}
				return nil
			}
			if d.IsDir() {
				if p != root && d.Name() == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			if !d.Type().IsRegular() {
				return nil
			}
			select {
			case jobs <- p:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	go func() { wg.Wait(); close(output); close(errors) }()
	r := report{}
	seen := map[string]int{}
	blocks := 0
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	dirty := false
	send := func() {
		snapshot := r
		snapshot.results = append([]result(nil), r.results...)
		publish(snapshot)
		dirty = false
	}
	for output != nil || errors != nil {
		select {
		case item, ok := <-output:
			if !ok {
				output = nil
				continue
			}
			if blocks >= maxResults {
				r.limited = true
				cancel()
				continue
			}
			blocks++
			r.hits += item.hits
			if idx, ok := seen[item.path]; ok {
				group := &r.results[idx]
				group.hits += item.hits
				// Copy before appending: published snapshots must stay immutable.
				lines := append([]line(nil), group.lines...)
				last := 0
				if len(lines) > 0 {
					last = lines[len(lines)-1].number
				}
				for _, l := range item.lines {
					if l.number > last {
						lines = append(lines, l)
					}
				}
				group.lines = lines
			} else {
				seen[item.path] = len(r.results)
				r.results = append(r.results, item)
				r.files++
			}
			dirty = true
		case _, ok := <-errors:
			if !ok {
				errors = nil
			} else {
				r.skipped++
				dirty = true
			}
		case <-ticker.C:
			if dirty {
				send()
			}
		}
	}
	send()
}

// An editor is an executable name or path, not a shell command.
// Never pass a search result through cmd.exe or a shell.
func findEditor(explicit string) (string, error) {
	for _, name := range []string{explicit, os.Getenv("SEEK_EDITOR"), os.Getenv("VISUAL"), os.Getenv("EDITOR")} {
		if name != "" {
			if p, err := exec.LookPath(name); err == nil {
				return p, nil
			}
			if explicit != "" {
				return "", fmt.Errorf("editor not found: %s", name)
			}
		}
	}
	if p, err := exec.LookPath("nvim"); err == nil {
		return p, nil
	}
	if runtime.GOOS == "windows" {
		for _, dir := range []string{os.Getenv("LOCALAPPDATA"), os.Getenv("ProgramFiles"), os.Getenv("ProgramFiles(x86)")} {
			if dir == "" {
				continue
			}
			for _, sub := range []string{"Programs/Microsoft VS Code/Code.exe", "Microsoft VS Code/Code.exe"} {
				p := filepath.Join(dir, filepath.FromSlash(sub))
				if st, err := os.Stat(p); err == nil && st.Mode().IsRegular() {
					return p, nil
				}
			}
		}
		if p, err := exec.LookPath("Code.exe"); err == nil {
			return p, nil
		}
	}
	return "", nil
}

func openFile(app *tview.Application, editor, path string, at int, nameOnly bool) (string, error) {
	var cmd *exec.Cmd
	terminal := false
	jumped := false
	if editor != "" {
		name := strings.ToLower(filepath.Base(editor))
		name = strings.TrimSuffix(name, ".exe")
		switch name {
		case "nvim", "vim", "vi", "nano":
			cmd = exec.Command(editor, fmt.Sprintf("+%d", at), "--", path)
			terminal, jumped = true, true
		case "code", "code-insiders", "codium":
			cmd = exec.Command(editor, "--goto", fmt.Sprintf("%s:%d:1", path, at))
			jumped = true
		case "notepad++":
			cmd = exec.Command(editor, fmt.Sprintf("-n%d", at), path)
			jumped = true
		case "gvim":
			cmd = exec.Command(editor, fmt.Sprintf("+%d", at), "--", path)
			jumped = true
		default:
			cmd = exec.Command(editor, path)
		}
	} else {
		switch runtime.GOOS {
		case "windows":
			if nameOnly {
				cmd = exec.Command("rundll32.exe", "url.dll,FileProtocolHandler", path)
			} else {
				cmd = exec.Command("notepad.exe", path)
			}
		case "darwin":
			cmd = exec.Command("open", path)
		default:
			cmd = exec.Command("xdg-open", path)
		}
	}
	if terminal {
		var runErr error
		if !app.Suspend(func() {
			cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
			runErr = cmd.Run()
		}) {
			return "", fmt.Errorf("could not suspend terminal UI")
		}
		if runErr != nil {
			return "", runErr
		}
	} else {
		if err := cmd.Start(); err != nil {
			return "", err
		}
		go func() { _ = cmd.Wait() }()
	}
	if jumped {
		return fmt.Sprintf("Open requested: %s:%d", filepath.Base(path), at), nil
	}
	return "Open requested (no line jump)", nil
}

func main() {
	editorFlag := flag.String("editor", "", "editor executable name or full path")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, "Usage: seek [-editor executable] [directory]"); flag.PrintDefaults() }
	flag.Parse()
	root := "."
	if flag.NArg() > 1 {
		flag.Usage()
		return
	}
	if flag.NArg() == 1 {
		root = flag.Arg(0)
	}
	editor, editorErr := findEditor(*editorFlag)
	if editorErr != nil {
		fmt.Fprintln(os.Stderr, editorErr)
		return
	}
	var err error
	root, err = filepath.Abs(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		fmt.Fprintln(os.Stderr, "Invalid directory:", root)
		return
	}
	app := tview.NewApplication().EnableMouse(true)
	input := tview.NewInputField().SetLabel("Search: ").SetFieldWidth(0).SetFieldBackgroundColor(tcell.ColorDefault).SetFieldTextColor(tcell.ColorWhite)
	status := tview.NewTextView().SetText("Type to search files and contents.")
	view := tview.NewTextView().SetDynamicColors(true).SetRegions(true).SetScrollable(true).SetWrap(true).SetWordWrap(false)
	header := tview.NewTextView().SetText("seek  |  " + root)
	footer := tview.NewTextView().SetText("Down/Enter: results  Tab: switch  Esc: back/quit")
	layout := tview.NewFlex().SetDirection(tview.FlexRow).AddItem(header, 1, 0, false).AddItem(input, 1, 0, true).AddItem(status, 1, 0, false).AddItem(view, 0, 1, false).AddItem(footer, 1, 0, false)
	var cancel context.CancelFunc = func() {}
	var generation int
	var current []result
	selected := 0
	activeLine := 0
	activeRegion := ""
	var timer *time.Timer
	done := make(chan struct{})
	defer close(done)
	defer func() {
		cancel()
		if timer != nil {
			timer.Stop()
		}
	}()
	selectResult := func(i int) {
		if len(current) == 0 {
			return
		}
		selected = max(0, min(i, len(current)-1))
		activeLine = current[selected].at
		id := fmt.Sprint(selected)
		activeRegion = id
		view.Highlight(id).ScrollToHighlight()
		footer.SetText("Up/Down: file  Left/Right: match  Enter: open  Esc: search")
	}
	render := func(r report, re *regexp.Regexp) {
		current = r.results
		var b strings.Builder
		for i, item := range current {
			if i > 0 {
				b.WriteString("[gray]────────────────────────────────────────[-]\n")
			}
			fmt.Fprintf(&b, "[\"%d\"][lightskyblue::b]%s[-:-:-]  [gray](%d matches)[-][\"\"]\n", i, highlight(item.path, re, "[lightskyblue::b]"), item.hits)
			if item.nameOnly {
				b.WriteString("[gray]  Filename match[-]\n")
			}
			last := 0
			for _, l := range item.lines {
				if last > 0 && l.number > last+1 {
					b.WriteString("[gray]       ···[-]\n")
				}
				last = l.number
				marker := " "
				if l.hit {
					marker = ">"
				}
				if l.hit {
					fmt.Fprintf(&b, "[\"%d:%d\"]", i, l.number)
				}
				fmt.Fprintf(&b, "[gray]%s %5d[-]", marker, l.number)
				if l.hit {
					b.WriteString("[\"\"]")
				}
				fmt.Fprintf(&b, "  %s\n", highlight(l.text, re, "[-:-:-]"))
			}
			b.WriteString("\n")
		}
		view.SetText(b.String())
		if len(current) > 0 {
			selected = min(selected, len(current)-1)
			if activeLine == 0 {
				activeLine = current[selected].at
			}
			if activeRegion == "" {
				activeRegion = fmt.Sprint(selected)
			}
			view.Highlight(activeRegion)
		}
		suffix := ""
		if r.limited {
			suffix = " | result limit reached"
		}
		status.SetText(fmt.Sprintf("%d matches in %d files | %d read errors%s", r.hits, r.files, r.skipped, suffix))
	}
	input.SetChangedFunc(func(q string) {
		cancel()
		if timer != nil {
			timer.Stop()
		}
		generation++
		g := generation
		current = nil
		selected = 0
		activeLine = 0
		activeRegion = ""
		view.Clear().ScrollToBeginning()
		view.Highlight()
		if strings.TrimSpace(q) == "" {
			status.SetText("Type to search files and contents.")
			return
		}
		re := regexp.MustCompile("(?i)" + regexp.QuoteMeta(q))
		ctx, c := context.WithCancel(context.Background())
		cancel = c
		status.SetText("Searching…")
		timer = time.AfterFunc(180*time.Millisecond, func() {
			search(ctx, root, re, func(r report) {
				if ctx.Err() != nil {
					return
				}
				select {
				case <-done:
					return
				default:
				}
				app.QueueUpdateDraw(func() {
					if g == generation {
						render(r, re)
					}
				})
			})
		})
	})
	openSelected := func() {
		if len(current) == 0 {
			return
		}
		item := current[selected]
		at := activeLine
		if at == 0 {
			at = item.at
		}
		message, err := openFile(app, editor, filepath.Join(root, item.path), at, item.nameOnly)
		if err != nil {
			status.SetText(err.Error())
		} else {
			status.SetText(message)
		}
	}
	view.SetHighlightedFunc(func(added, removed, remaining []string) {
		if len(added) == 0 {
			return
		}
		var i, n int
		count, _ := fmt.Sscanf(added[0], "%d:%d", &i, &n)
		if count >= 1 && i >= 0 && i < len(current) {
			selected = i
			activeRegion = added[0]
			activeLine = current[i].at
			if count == 2 {
				activeLine = n
			}
		}
	})
	focusSearch := func() {
		app.SetFocus(input)
		footer.SetText("Down/Enter: results  Tab: switch  Esc: back/quit")
	}
	focusResults := func() {
		app.SetFocus(view)
		if len(current) > 0 {
			selectResult(selected)
		}
		footer.SetText("Up/Down: file  Left/Right: match  Enter: open  Esc: search")
	}
	moveMatch := func(direction int) {
		if len(current) == 0 {
			return
		}
		item := current[selected]
		next := 0
		for _, l := range item.lines {
			if !l.hit {
				continue
			}
			if direction > 0 && l.number > activeLine {
				next = l.number
				break
			}
			if direction < 0 && l.number < activeLine {
				next = l.number
			}
		}
		if next != 0 {
			activeLine = next
			activeRegion = fmt.Sprintf("%d:%d", selected, next)
			view.Highlight(activeRegion).ScrollToHighlight()
		}
	}
	app.SetInputCapture(func(e *tcell.EventKey) *tcell.EventKey {
		inSearch := app.GetFocus() == input
		switch e.Key() {
		case tcell.KeyCtrlC:
			app.Stop()
			return nil
		case tcell.KeyEscape:
			if inSearch {
				app.Stop()
			} else {
				focusSearch()
			}
			return nil
		case tcell.KeyTab, tcell.KeyBacktab:
			if inSearch {
				focusResults()
			} else {
				focusSearch()
			}
			return nil
		case tcell.KeyDown:
			if inSearch {
				focusResults()
			} else {
				selectResult(selected + 1)
			}
			return nil
		case tcell.KeyUp:
			if !inSearch {
				if selected == 0 {
					focusSearch()
				} else {
					selectResult(selected - 1)
				}
				return nil
			}
		case tcell.KeyEnter:
			if inSearch {
				focusResults()
			} else {
				openSelected()
			}
			return nil
		case tcell.KeyLeft:
			if !inSearch {
				moveMatch(-1)
				return nil
			}
		case tcell.KeyRight:
			if !inSearch {
				moveMatch(1)
				return nil
			}
		case tcell.KeyRune:
			if !inSearch && e.Rune() == '/' {
				focusSearch()
				return nil
			}
		}
		return e
	})
	if err := app.SetRoot(layout, true).SetFocus(input).Run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}
