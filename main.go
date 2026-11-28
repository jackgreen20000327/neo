
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/andybalholm/brotli"
)

const PPQ = 480
const Key = "6VhgVZUFqQaE"

type Score struct {
	Parts []Part `xml:"part"`
}

type Part struct {
	Measures []Measure `xml:"measure"`
}

type Measure struct {
	Items []Item `xml:",any"`
}

type Item struct {
	XMLName xml.Name
	Data    string `xml:",innerxml"`
}

type Note struct {
	Pitch struct {
		Step   string `xml:"step"`
		Alter  int    `xml:"alter"`
		Octave int    `xml:"octave"`
	} `xml:"pitch"`

	Duration int       `xml:"duration"`
	Rest     *struct{} `xml:"rest"`
	Chord    *struct{} `xml:"chord"`
	Grace    *struct{} `xml:"grace"`
}

type Event struct {
	Tick int
	Data []byte
}

func decodeIBE(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	key := []byte(Key)
	offset := len(data) % 10

	for i := range data {
		data[i] ^= key[(i+offset)%len(key)]
	}

	reader := brotli.NewReader(bytes.NewReader(data))
	return io.ReadAll(reader)
}

func parseItem(item Item, target any) error {
	content := "<item>" + item.Data + "</item>"
	return xml.Unmarshal([]byte(content), target)
}

func pitchToMIDI(n Note) int {
	steps := map[string]int{
		"C": 0, "D": 2, "E": 4,
		"F": 5, "G": 7, "A": 9,
		"B": 11,
	}

	return (n.Pitch.Octave+1)*12 +
		steps[n.Pitch.Step] + n.Pitch.Alter
}

func variableLength(value int) []byte {
	result := []byte{byte(value & 0x7F)}

	for value >>= 7; value > 0; value >>= 7 {
		result = append(
			[]byte{byte(value&0x7F) | 0x80},
			result...,
		)
	}

	return result
}

func tempoEvent(tick int, bpm float64) Event {
	us := int(60000000 / bpm)

	return Event{
		Tick: tick,
		Data: []byte{
			0xFF, 0x51, 0x03,
			byte(us >> 16),
			byte(us >> 8),
			byte(us),
		},
	}
}

func xmlToMIDI(data []byte) ([]byte, error) {
	var score Score

	if err := xml.Unmarshal(data, &score); err != nil {
		return nil, err
	}

	if len(score.Parts) == 0 {
		return nil, fmt.Errorf("no score parts found")
	}

	events := []Event{
		tempoEvent(0, 120),
		{0, []byte{0xC0, 0}},
	}

	for _, part := range score.Parts {
		divisions := 1
		position := 0

		for _, measure := range part.Measures {
			measureStart := position
			measureEnd := position
			lastNoteStart := position

			for _, item := range measure.Items {
				switch item.XMLName.Local {

				case "attributes":
					var a struct {
						Divisions int `xml:"divisions"`
					}

					if err := parseItem(item, &a); err != nil {
						return nil, err
					}

					if a.Divisions > 0 {
						divisions = a.Divisions
					}

				case "direction":
					var d struct {
						Offset int `xml:"offset"`
						Sound struct {
							Tempo float64 `xml:"tempo,attr"`
						} `xml:"sound"`
					}

					if err := parseItem(item, &d); err != nil {
						return nil, err
					}

					if d.Sound.Tempo > 0 {
						tick := position +
							d.Offset*PPQ/divisions

						if tick >= 0 {
							events = append(events,
								tempoEvent(tick, d.Sound.Tempo))
						}
					}

				case "backup", "forward":
					var move struct {
						Duration int `xml:"duration"`
					}

					if err := parseItem(item, &move); err != nil {
						return nil, err
					}

					ticks := move.Duration * PPQ / divisions

					if item.XMLName.Local == "backup" {
						position -= ticks
					} else {
						position += ticks
					}

				case "note":
					var note Note

					if err := parseItem(item, &note); err != nil {
						return nil, err
					}

					if note.Grace != nil {
						continue
					}

					duration := note.Duration * PPQ / divisions
					start := position

					if note.Chord != nil {
						start = lastNoteStart
					} else {
						lastNoteStart = start
						position += duration
					}

					end := start + duration

					if note.Rest == nil && duration > 0 {
						pitch := pitchToMIDI(note)

						if pitch >= 0 && pitch <= 127 && start >= 0 {
							events = append(events,
								Event{start, []byte{
									0x90, byte(pitch), 80,
								}},
								Event{end, []byte{
									0x80, byte(pitch), 0,
								}},
							)
						}
					}

					if end > measureEnd {
						measureEnd = end
					}
				}

				if position > measureEnd {
					measureEnd = position
				}
			}

			if measureEnd < measureStart {
				measureEnd = measureStart
			}

			position = measureEnd
		}
	}

	sort.SliceStable(events, func(i, j int) bool {
		if events[i].Tick != events[j].Tick {
			return events[i].Tick < events[j].Tick
		}

		// 同一时间先结束旧音符，再开始新音符。
		return events[i].Data[0] == 0x80 &&
			events[j].Data[0] != 0x80
	})

	var track bytes.Buffer
	lastTick := 0

	for _, event := range events {
		track.Write(variableLength(event.Tick - lastTick))
		track.Write(event.Data)
		lastTick = event.Tick
	}

	// End of Track
	track.Write([]byte{0x00, 0xFF, 0x2F, 0x00})

	var midi bytes.Buffer

	// MIDI Header
	midi.WriteString("MThd")
	binary.Write(&midi, binary.BigEndian, uint32(6))
	binary.Write(&midi, binary.BigEndian, uint16(0))
	binary.Write(&midi, binary.BigEndian, uint16(1))
	binary.Write(&midi, binary.BigEndian, uint16(PPQ))

	// MIDI Track
	midi.WriteString("MTrk")
	binary.Write(&midi, binary.BigEndian, uint32(track.Len()))
	midi.Write(track.Bytes())

	return midi.Bytes(), nil
}

func convert(path string) error {
	xmlData, err := decodeIBE(path)
	if err != nil {
		return fmt.Errorf("IBE decode: %w", err)
	}

	midi, err := xmlToMIDI(xmlData)
	if err != nil {
		return fmt.Errorf("MIDI conversion: %w", err)
	}

	output := strings.TrimSuffix(
		path, filepath.Ext(path),
	) + ".mid"

	file, err := os.OpenFile(
		output,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0644,
	)
	if err != nil {
		return err
	}
	defer file.Close()

	if _, err := file.Write(midi); err != nil {
		return err
	}

	fmt.Println("Converted:", output)
	return nil
}

func main() {
	files := os.Args[1:]

	if len(files) == 0 {
		files, _ = filepath.Glob("*.ibe")
	}

	if len(files) == 0 {
		fmt.Println("Usage: ibe2midi.exe song.ibe")
		return
	}

	failed := false

	for _, path := range files {
		if err := convert(path); err != nil {
			fmt.Println("Error:", path, err)
			failed = true
		}
	}

	if failed {
		os.Exit(1)
	}
}
