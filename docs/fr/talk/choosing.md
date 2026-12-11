# Appel, événement ou copie ?

À la fin de cette page, vous savez laquelle des trois voies utiliser quand un service a besoin d'un
autre, et ce que chacune vous coûte.

Les applications de l'exemple gardent leurs propres bases. Pour obtenir les permissions d'Ada,
annoncer son inscription ou lire son adresse, le paquet propose trois moyens :

```
la réponse maintenant, pour continuer                  ──►  un appel
faire savoir qu'une chose s'est produite               ──►  un événement
lire les lignes d'un autre à côté des siennes          ──►  une copie
```

## Un appel

Utilisez-le pour lire un enregistrement ou vérifier une valeur quand votre code ne peut pas continuer
sans la réponse. Pour autoriser la lecture des statistiques, la politique d'`analytics` demande à
`iam` les permissions d'Ada.

- Sans réponse conservée, l'appel lit les permissions chez `iam`. Avec une réponse conservée, les
  appels suivants réutilisent cette liste jusqu'à son expiration ou son effacement lors d'un changement
  de rôles.
- Si `iam` est arrêté et qu'aucune réponse n'est conservée, la demande de permissions échoue.
- L'appel ne fait pas partie de votre transaction : si votre code échoue ensuite, ce que l'autre
  service a fait reste fait.

[Appeler un autre service](/fr/talk/calls).

## Un événement

Utilisez un événement quand votre action n'attend pas le résultat des traitements déclenchés ailleurs.
L'action d'inscription d'`iam` annonce `UserRegistered`. La fonction `send_welcome` de `notifications`
prépare le mail de bienvenue.

- L'action d'inscription n'attend pas `send_welcome`. Ajouter une application qui
  traite `UserRegistered` ne change pas cette action.
- Le traitement peut avoir lieu après le redémarrage du consommateur. Avec Redis Streams, chaque
  application reprend les événements conservés dans le flux à sa propre position de lecture.
- Un échec de `send_welcome` n'annule pas l'inscription déjà validée chez `iam`.

[Publier et traiter des événements](/fr/talk/events).

## Une copie

Utilisez une copie pour lister, filtrer, trier ou joindre les données d'une autre application avec vos
tables. Pour préparer le mail de bienvenue, `send_welcome` lit le nom et l'adresse d'Ada dans la copie
locale des utilisateurs de `notifications`.

- La lecture est une requête locale, qui fonctionne même quand le propriétaire est arrêté.
- La copie a un temps de retard : celui que met l'annonce à être traitée.
- Les modifications des utilisateurs passent par `iam`. Le paquet applique ensuite les annonces
  d'`iam` à la copie locale de `notifications`.

[Garder une copie](/fr/talk/copies).

## Quand deux semblent convenir

| Situation | Choix |
|---|---|
| une valeur qui doit être exacte à l'instant | appel |
| une liste avec des colonnes d'un autre service | copie |
| un travail à déclencher ailleurs | événement |
| un travail dont il faut connaître le résultat | appel |
