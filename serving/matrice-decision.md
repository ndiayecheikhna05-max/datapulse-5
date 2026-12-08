# C1 – Matrices de décision

Notes de 1 à 5 (5 = meilleur), multipliées par le poids du critère. Les notes sont des estimations
pour **notre contexte** (un seul serveur, profil léger < 11 Go, indicateurs par région et par fenêtre
de temps) ; elles sont à étayer dans le rapport avec les documentations officielles.

## 1. Base NoSQL

Options autorisées par le sujet : Cassandra, HBase, MongoDB, Elasticsearch.
Critères imposés : adéquation aux requêtes, latence, scalabilité, empreinte mémoire, maîtrise par l'équipe.

Poids : l'adéquation aux requêtes et l'empreinte mémoire comptent le plus (le tableau de bord filtre
et agrège par région et par période, et il ne reste qu'environ 2 Go pour toute la partie C) ;
la scalabilité compte le moins (déploiement sur un seul serveur).

| Critère | Poids | MongoDB | Elasticsearch | Cassandra | HBase |
|---|:-:|:-:|:-:|:-:|:-:|
| Adéquation aux requêtes (filtres par région/période, agrégats, dernier indicateur) | 3 | 5 | 4 | 2 | 2 |
| Latence de lecture pour le tableau de bord | 2 | 4 | 5 | 4 | 3 |
| Scalabilité | 1 | 4 | 4 | 5 | 5 |
| Empreinte mémoire | 3 | 4 | 2 | 1 | 1 |
| Maîtrise par l'équipe | 2 | 4 | 3 | 2 | 2 |
| **Total pondéré (max 55)** | | **47** | **38** | **26** | **24** |

Justification des notes :

- **MongoDB** : modèle document adapté à « un indicateur par région et par fenêtre », index composés
  (`region`, `window_start`), agrégations natives ; cache WiredTiger réglable (0,25 Go ici) ;
  pilote Python simple (`pymongo`) et connecteur intégré à Metabase.
- **Elasticsearch** : agrégations très rapides, mais JVM gourmande (taille de tas recommandée
  d'au moins 1 Go) et moins pratiquée par l'équipe.
- **Cassandra** : excellente en écriture et en scalabilité, mais une table par requête et pas
  d'agrégats libres ; JVM lourde pour un seul serveur.
- **HBase** : accès par clé de ligne uniquement (agrégats via Phoenix ou Spark), nécessite
  RegionServer + ZooKeeper en plus de HDFS : trop lourd pour le profil léger.

**Choix : MongoDB** (47/55).

## 2. Outil de visualisation

Critère éliminatoire : se connecter à MongoDB **sans licence payante**.

| Critère | Poids | Metabase | Grafana | Superset |
|---|:-:|:-:|:-:|:-:|
| Connexion à MongoDB sans licence payante (éliminatoire) | – | oui (pilote intégré) | **non** (source MongoDB officielle réservée à Grafana Enterprise) | **non** (pas de connecteur natif) |
| Empreinte mémoire | 2 | 3 | 5 | 2 |
| Rafraîchissement automatique ≤ 60 s | 2 | 4 | 5 | 4 |
| Export du tableau de bord en JSON | 2 | 3 | 5 | 3 |
| Simplicité de déploiement Docker | 1 | 4 | 5 | 2 |
| Maîtrise par l'équipe | 1 | 4 | 3 | 2 |
| **Total pondéré (max 40)** | | **28** | 38 (éliminé) | 22 (éliminé) |

Grafana obtient le meilleur total mais ne remplit pas le critère éliminatoire ; Superset non plus.

**Choix : Metabase** (28/40, seul outil retenu après le critère éliminatoire).
Export JSON du tableau de bord : API REST de Metabase (`GET /api/dashboard/<id>`), voir
`dashboard/export_metabase.py`.
