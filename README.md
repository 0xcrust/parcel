# Understanding Parcel

*A companion to the Parcel source tree*

Parcel distributes large immutable files — build artifacts, model weights, database snapshots — to a group of machines that trust each other. A central HTTP server always has the file, but developers who already hold pieces of it pass those pieces to one another over a peer-to-peer network. Every piece is checked against a cryptographic hash before it is accepted, so a colleague's machine can be a source without being trustworthy with your bytes.

This book explains how the implementation in `src/` works and why it takes the shape it does. It is written to be read beside the code: each chapter points you at the exact files and functions to open, gives you a concrete case to reason through, and then shows what the code does with it. The repository supplies the complete implementation; these pages supply the reasoning that makes the implementation legible.

[Read the introduction](00-preface.md) · [Contents](#contents) · [Source index](source-index.md)

## Contents

**Starting point**
- [Introduction: the problem and the shape of the answer](00-preface.md)

**Part I · Establish what can be trusted**
- [Chapter 1: Naming a file by its contents](01-content-identity.md)
- [Chapter 2: A store that never lies](02-content-store.md)

**Part II · Ask a neighbour for bytes**
- [Chapter 3: Three questions for a neighbour](03-wire-protocol.md)
- [Chapter 4: One task owns the conversation](04-swarm-loop.md)
- [Chapter 5: Who is allowed to speak](05-identity-and-trust.md)

**Part III · Fill the gaps with an origin**
- [Chapter 6: The origin and the hazards of Range requests](06-origin.md)

**Part IV · Choose, coordinate, deliver**
- [Chapter 7: Deciding who fetches what](07-scheduling-policy.md)
- [Chapter 8: Turning decisions into bytes](08-download-driver.md)
- [Chapter 9: A conversation through a socket](09-daemon-and-cli.md)

**Putting it together**
- [Chapter 10: One gigabyte, five nodes, one dead peer](10-system-in-action.md)
- [Source index](source-index.md)

## Preview with mdBook

From the repository root, install mdBook once and start the local preview.

```sh
cargo install mdbook --version 0.5.4 --locked
mdbook serve parcel-book2 --open
```

Visit [localhost:3000](http://localhost:3000). To generate the static site without starting a server, run `mdbook build parcel-book2`. Git ignores the generated `parcel-book2/book/` directory.

Edit the numbered files here. The [sidebar](src/SUMMARY.md) uses symbolic links in `src/` to keep one copy of each chapter. The preface opens the book, and `index.md` points to `00-preface.md` for GitHub Pages. The mdBook link `src/source-index.md` points to `source-index.md` so the source index has its own URL.

## Publish with GitHub Pages

1. Push the Parcel repository to GitHub, including this directory and the [Pages workflow](../.github/workflows/parcel-book2.yml) at the repository root.
2. In **Settings → Pages → Build and deployment**, choose **GitHub Actions** as the source.
3. Open **Actions → Publish Understanding Parcel → Run workflow**, select the default branch, and run it. Follow the deployment URL when the job succeeds.

Future pushes to the default branch that change this book or its workflow deploy automatically. Only the generated site in `parcel-book2/book/` is uploaded to Pages.
