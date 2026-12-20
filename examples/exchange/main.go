// Command exchange runs one fixed, two-way build exchange over an already
// authenticated private byte stream. Standard output is reserved for frames.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	"github.com/WillBeebe/pactum"
	"github.com/WillBeebe/speculum"
)

type channel struct {
	in  *bufio.Scanner
	out io.Writer
}

func decode(b []byte, v any) error {
	if err := json.Unmarshal(b, v); err != nil {
		return err
	}
	if !bytes.Equal(b, encode(v)) {
		return errors.New("noncanonical JSON")
	}
	return nil
}
func (c channel) send(v any) error { return json.NewEncoder(c.out).Encode(v) }
func (c channel) receive(v any) error {
	if c.in.Scan() {
		return decode(c.in.Bytes(), v)
	}
	if err := c.in.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func run(c channel, me int, local, remote string) error {
	party, err := pactum.GenerateKeypair(local)
	if err != nil {
		return err
	}
	key, pub, err := speculum.GenerateKeyPair(local, time.Now())
	if err != nil {
		return err
	}
	var p pair
	p[me] = pin{party.PublicDoc(), pub, runtime.GOOS + "/" + runtime.GOARCH, runtime.Version()}
	// Alternate reads and writes, including the initial identity exchange.
	for i := range 2 {
		if i == me {
			err = c.send(p[i])
		} else {
			err = c.receive(&p[i])
		}
		if err != nil {
			return err
		}
	}
	if p[1-me].Party.PartyID != remote {
		return errors.New("unexpected peer")
	}
	if err := p.validate(); err != nil {
		return err
	}
	pins := hash(encode(p))
	fmt.Fprintln(os.Stderr, local, "session pins SHA-256", pins)
	if err := os.WriteFile("pins.json", encode(p), 0600); err != nil {
		return err
	}

	for i := range 2 {
		requesting := i == me
		var o offer
		if requesting {
			o = fresh()
			err = c.send(o)
		} else {
			err = c.receive(&o)
		}
		if err != nil {
			return err
		}
		j := p.job(o, i)
		if !j.validAt(time.Now()) {
			return errors.New("offer outside clock window")
		}
		proposal, err := j.proposal()
		if err != nil {
			return err
		}
		own, err := pactum.ApproveProposal(proposal, party, time.Now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return err
		}
		var a pactum.Agreement
		var d delivery
		if requesting {
			var approval pactum.Approval
			if err = c.receive(&approval); err != nil {
				return err
			}
			a, err = pactum.BindApprovals(proposal, []pactum.Approval{own, approval}, p.trusted(), nil)
			if err != nil {
				return err
			}
			if err = p.authorize(j, a, time.Now()); err != nil {
				return err
			}
			if err = c.send(a); err != nil {
				return err
			}
			if err = c.receive(&d); err != nil {
				return err
			}
		} else {
			if err = c.send(own); err != nil {
				return err
			}
			if err = c.receive(&a); err != nil {
				return err
			}
			if err = p.authorize(j, a, time.Now()); err != nil {
				return err
			}
			fmt.Fprintln(os.Stderr, local, "accepted", o.Nonce, "for", j.Request.Owner)
			d, err = provide(p, j, a, key)
			if err != nil {
				return err
			}
			if err = verify(p, i, j, a, d); err != nil {
				return err
			}
			if err = c.send(d); err != nil {
				return err
			}
		}
		if err = verify(p, i, j, a, d); err != nil {
			return err
		}
		if err = save(i, j, a, d); err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, local, "verified", o.Nonce, "released", d.Proof.Receipt.After.ActiveReservations, "active")
	}
	report, err := audit(pins)
	if err != nil {
		return err
	}
	if err = os.WriteFile("comparison.json", encode(report), 0600); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, local, report.Verdict)
	return nil
}

func main() {
	var err error
	switch {
	case len(os.Args) == 3 && os.Args[1] == "verify":
		var rep speculum.ComparisonReport
		rep, err = audit(os.Args[2])
		if err == nil {
			err = json.NewEncoder(os.Stdout).Encode(rep)
		}
	case len(os.Args) == 4 && (os.Args[1] == "first" || os.Args[1] == "second"):
		me := 0
		if os.Args[1] == "second" {
			me = 1
		}
		in := bufio.NewScanner(os.Stdin)
		in.Buffer(nil, 16<<20)
		err = run(channel{in, os.Stdout}, me, os.Args[2], os.Args[3])
	case len(os.Args) == 4 && os.Args[1] == "receive":
		err = receiveFramed(os.Stdin, os.Stdout, os.Args[2], os.Args[3])
	case len(os.Args) >= 2 && (os.Args[1] == "run" || os.Args[1] == "local"):
		err = runExchangeCLI(os.Args[1], os.Args[2:])
	default:
		err = errors.New("usage: exchange first|second|receive SELF PEER, exchange run [flags] HOST OUTPUT, exchange local [flags] OUTPUT, or exchange verify PIN_SHA256")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
