# Programmes dans d'autres langages

À la fin de cette page, la passerelle, écrite dans un autre langage, interroge `iam` et signe
l'identité que les services acceptent.

Tout ce qui voyage entre les services est du JSON. Un programme en Node ou en Go prend part au
système sans bibliothèque Rust, en respectant les formats de cette page.

## Appeler un service

La passerelle demande à `iam` qui détient un jeton. En Node, l'appel entier tient dans une fonction :

```js
// gateway/rpc.mjs
import { createHmac, randomUUID } from 'node:crypto';

export async function rpc(service, version, message, payload) {
    const path = `/${service}/rpc/${version}/${message}`;
    const body = JSON.stringify({ payload });
    const timestamp = String(Math.floor(Date.now() / 1000));
    // refusé par RejectReplays s'il revient une seconde fois
    const context = JSON.stringify({ 'call-id': randomUUID() });
    const signature = createHmac('sha256', process.env.RPC_SECRET)
        .update([timestamp, path, body, context].join('\n'))
        .digest('hex');

    const response = await fetch(`${process.env.IAM_HOST}${path}`, {
        method: 'POST',
        body,
        headers: {
            'Content-Type': 'application/json',
            Accept: 'application/json',
            'X-Rpc-Timestamp': timestamp,
            'X-Rpc-Context': context,
            'X-Rpc-Signature': signature,
        },
    });

    // iam ne connaît pas ce qui est demandé
    if (response.status === 404) {
        return null;
    }

    if (!response.ok) {
        throw new Error(`${path} a répondu ${response.status}`);
    }

    return response.json();
}
```

```js
// gateway/user.mjs
import { rpc } from './rpc.mjs';

export function userOfToken(token) {
    return rpc('iam', 1, 'find-user-by-token', { token });
}
```

La vérification des jetons appartient à votre application : `iam` répond à `FindUserByToken` avec la
sienne, comme il répond à [`Grants`](/fr/talk/calls#iam-repond).

## Signer l'identité

```js
// gateway/identity.mjs
import { createHmac } from 'node:crypto';

export function identity(id) {
    const claims = { sub: id, exp: Math.floor(Date.now() / 1000) + 60 };
    const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');

    return `${payload}.` + createHmac('sha256', process.env.GATEWAY_SECRET).update(payload).digest('hex');
}
```

La passerelle retire toujours l'en-tête `X-Identity` envoyé par le client avant d'ajouter le sien.

## Un événement

```json
{
  "id": "0191f3c2-8a41-7c2e-9b55-3f1c7d0a4e88",
  "emitter": "iam",
  "name": "iam.user.registered",
  "payload": { "id": 42 },
  "headers": { "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-5e1c2f0a9b3d4e6f-01" },
  "emitted_at": "2026-12-02T09:14:03.512000Z",
  "recipients": [],
  "stream": "default",
  "version": 1
}
```

`id` ne change pas d'un envoi à l'autre : c'est lui qui permet de ne traiter l'événement qu'une fois.

## Le flux Redis

| Élément | Valeur |
|---|---|
| clé du flux | `stream:{stream}`, `{stream}` étant le champ `stream` de l'enveloppe |
| publication | `XADD {clé} * envelope {json}` |
| lecture | un groupe au nom du programme |
| création du groupe | à partir de `0` |
| acquittement | `XACK` après traitement |

## Annoncer des lignes à copier

Un programme peut être le propriétaire d'une copie. Il annonce chaque changement :

```json
{
  "id": "0191f3c2-8a41-7c2e-9b55-3f1c7d0a4e88",
  "emitter": "iam",
  "name": "microservice.shadow.changed",
  "payload": {
    "source": "users",
    "key": 42,
    "attributes": { "name": "Ada", "email": "ada@example.com", "updated_at": "2026-12-02T09:14:03Z" }
  },
  "headers": {},
  "emitted_at": "2026-12-02T09:14:03.512000Z",
  "recipients": [],
  "stream": "default",
  "version": 1
}
```

`source` est la table d'origine, `key` l'identifiant de la ligne et `attributes` les colonnes
copiées. Une suppression s'annonce avec un `deleted_at` parmi les attributs.

## Les réponses gardées

Elles sont dans le Redis commun, en JSON, sous la clé choisie par le client précédée de
`RPC_CACHE_PREFIX`. Un programme qui modifie la donnée les efface :

```
GET iam:user:42   →   {"id":42,"name":"Ada"}
DEL iam:user:42
```
