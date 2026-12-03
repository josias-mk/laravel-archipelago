# Appel, événement ou copie ?

À la fin de cette page, vous savez laquelle des trois voies utiliser quand un service a besoin d'un
autre, et ce que chacune vous coûte.

Un service n'accède jamais au code, aux tables ni à la base d'un autre. Il a trois voies, et c'est ce
dont il a besoin qui décide.

```
la réponse maintenant, pour continuer                  ──►  un appel
faire savoir qu'une chose s'est produite               ──►  un événement
lire les lignes d'un autre à côté des siennes          ──►  une copie
```

## Un appel

Utilisez-le pour lire un enregistrement ou vérifier une valeur quand votre code ne peut pas continuer
sans la réponse. `analytics` demande à `iam` qui est derrière une demande avant de répondre.

- La réponse est à jour, ou gardée jusqu'à ce que le propriétaire l'oublie.
- Si `iam` est arrêté et que rien n'est gardé, la demande échoue.
- L'appel ne fait pas partie de votre transaction : si votre code échoue ensuite, ce que l'autre
  service a fait reste fait.

[Appeler un autre service](/fr/talk/calls).

## Un événement

Utilisez-le quand vous n'attendez aucun résultat et n'avez pas à savoir qui réagit. `iam` annonce
qu'un utilisateur s'est inscrit ; `notifications` lui écrit et `analytics` compte l'inscription.

- L'annonceur continue sans attendre. Ajouter un service qui réagit ne le change pas.
- La réaction arrive après, parfois bien après si le service qui écoute est arrêté. Elle n'est pas
  perdue pour autant.
- Un échec chez celui qui écoute ne remonte pas à l'annonceur.

[Publier et traiter des événements](/fr/talk/events).

## Une copie

Utilisez-la pour lister, filtrer, trier ou joindre sur les données d'un autre. `notifications` écrit
à des utilisateurs : il garde leur nom et leur adresse chez lui.

- La lecture est une requête locale, qui fonctionne même quand le propriétaire est arrêté.
- La copie a un temps de retard : celui que met l'annonce à être traitée.
- Seul le propriétaire écrit les données.

[Garder une copie](/fr/talk/copies).

## Quand deux semblent convenir

| Situation | Choix |
|---|---|
| une valeur qui doit être exacte à l'instant | appel |
| une liste avec des colonnes d'un autre service | copie |
| un travail à déclencher ailleurs | événement |
| un travail dont il faut connaître le résultat | appel |
