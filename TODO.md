# To do

What navette does not do yet. Some items wait for another project; most of
the others are only worth doing if someone asks.

## Waiting for other projects

- **`navette-eio-ssl` on opam.** It needs a release of eio-ssl that works
  with Eio 1.4 and later
  ([eio-ssl#27](https://github.com/anmonteiro/eio-ssl/issues/27)). The
  other packages do not depend on it, and can be released before.
- **OpenSSL: session resumption for clients, and read-ahead**, with which a
  large HTTP/1.1 download takes about 11% less CPU. The functions that they
  need are merged in ocaml-ssl (savonet/ocaml-ssl#190 and #199), but not
  released. The branch `openssl-unreleased` has the code, to merge then.
- **`navette-async-ssl`**, OpenSSL for Async: async_ssl does not build with
  OpenSSL 4 yet.
- **httpun and h2.** navette has its own copies, with changes
  (`vendor/README.md`). The changes are to be proposed to both projects,
  and each one dropped from here once it is in a release.
- **OpenSSL: the time of small requests.** When requests go one at a time,
  each read first fails because nothing has come yet, and is then done
  again. To avoid it, eio-ssl and lwt_ssl would need a read that does not
  raise an exception in this case.

## At the release

- Add its date to `CHANGES.md`.
- Check the links from the documentation to ocaml.org: these pages exist
  only once the packages are published.

## Client

- **Proxies**: authentication other than Basic (Digest, NTLM, Negotiate);
  SOCKS 4, which now makes the request fail; settings of the proxy's own
  for TLS, such as a client certificate or other CAs; and session
  resumption with the proxy.
- **`https://` proxies with OpenSSL**, for `https` URLs. These requests
  fail: ocaml-ssl cannot run TLS inside TLS. A pair of sockets, and a task
  that copies between them, would do it.
- **Client certificates**: encrypted PEM keys with ocaml-tls, which x509
  does not read (it reads PKCS #12, with its password), and a certificate
  for each host or request. OpenSSL already takes encrypted keys, in a
  context made by the program.
- **Revoked certificates.** Neither TLS library checks whether a server's
  certificate was revoked, and neither do most HTTP libraries. x509 can
  use revocation lists (`chain_of_trust ~crls`), but the client would have
  to fetch them, keep them, and decide what to do when it cannot.

## WebSockets

- **Compression** (`permessage-deflate`, RFC 7692).
- **WebSockets over HTTP/2** (RFC 8441). It needs changes in h2, and only
  helps a program that opens many of them to the same host.

## Sessions and router

- **Static files** in the router. `navette-kit` has what the headers need
  (`Conditional.check` and `Range`).
- **`SameSite`** in the cookie jar, which does not enforce it.
