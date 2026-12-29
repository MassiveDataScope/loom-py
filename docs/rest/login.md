# Browser login

`app.rest.login` signs people in from a browser through an OpenID Connect provider such as
Cognito, Auth0 or Keycloak. It is off by default: without the section no route is mounted
and no cookie is written. Install its extra:

```bash
pip install "loom-kernel[rest,login]"
```

```yaml
secrets:
  login: {secretsmanager: /shop/login}
app:
  rest:
    login:
      issuer: https://idp.example.com
      client: {id: shop-web, secret: "${secrets:login}"}
      url: https://shop.example.com
      # optional, with their defaults
      scopes: [openid]
      path: /auth
      expiry: {idle: 3600, total: 43200}   # seconds
```

- `issuer` is written exactly as the provider names itself; its addresses are read from its
  discovery document.
- `client` is a client with a secret. Register `<url><path>/callback` as its callback, here
  `https://shop.example.com/auth/callback`. The cookies are encrypted with keys derived from
  the secret, so changing it signs everyone out.
- `url` is the address people open, and the one that must route `path` to loom. It is
  `https`; only `localhost` may be `http`.
- `expiry` ends a session after `idle` seconds without use, and after `total` in any case.
  Make the refresh token of the client last as long as `total`.

## Routes

| Route | What it does |
|---|---|
| `GET /auth/login` | Sends the person to the provider |
| `GET /auth/callback` | Receives them back, checks the answer and opens the session |

`/auth/login` takes two optional parameters:

- `back`: the page to return to, `/` when omitted. A page outside `url` answers `400`.
- `prompt=login`: asks for the credentials again. Without it the provider may let the person
  in on its own cookie. Cognito's classic hosted pages ignore it; managed login honours it.

When the login fails the person returns to the site, never to a page of JSON:

| Address | Meaning | Log |
|---|---|---|
| `<url>/?login=refused` | The person cancelled, or the answer was not the expected one | `loom.http.login_refused` |
| `<url>/?login=unavailable` | The provider could not answer | `loom.http.login_unavailable` |

Show a message there. Do not send the person back to `/auth/login` by yourself, or a
failure becomes a loop.

## Cookies

| Cookie | Holds | Lasts |
|---|---|---|
| `__Host-login` | The attempt in progress | 10 minutes |
| `__Host-session` | The refresh token | `expiry.total` |
| `__Host-activity` | The last use | `expiry.idle` |

All are encrypted, `HttpOnly` and `Secure`. The session ones are `SameSite=Strict`, so a
browser sends them only to `url`. No session is kept on the server: a stolen copy of both
cookies is valid until they expire.

## In a deployment of several services

One Lambda service declares the login, and only that one mounts its routes and opens its
secret:

```yaml
services:
  login:
    runtime: {kind: lambda}
    trigger: {source: http, login: true, exposure: internet}
    secrets: [login]
```

It needs network access to the provider and no store. Give the function more than 25
seconds of `timeout_s`, the time loom waits for the provider.
