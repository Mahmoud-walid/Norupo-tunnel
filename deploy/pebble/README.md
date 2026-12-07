Configuration for `compose.local-acme.yml`.

`pebble.minica.pem` is the public test root that Pebble's own HTTPS API
certificate chains to, copied unchanged from the Pebble repository
(<https://github.com/letsencrypt/pebble>, `test/certs/`, MPL-2.0). The edge
trusts it only to reach Pebble's ACME directory. Its private key is
published too, so never trust it anywhere else.
