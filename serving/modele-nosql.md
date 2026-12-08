# C4 – Modèle de données NoSQL (MongoDB)

Modèle **guidé par les requêtes** (*query-driven*) du tableau de bord Metabase (10 indicateurs de la fiche de cadrage v2 : 5 temps réel, 2 croisés, 3 batch).

## 1. Besoins de lecture du tableau de bord

| # | Requête du tableau de bord | Collection cible | Clé / Index utilisé |
|---|---|---|---|
| R1 | Dernières fenêtres temps réel par région (température actuelle et max, pluie : Open-Meteo ; humidité du sol, alertes : capteurs) | `indicateurs_temps_reel` | `(region, window_start desc)` |
| R2 | Carte / vue synthétique actuelle des 14 régions (état immédiat + écart vs 1990) | `resume_regions` | `_id` (`region`) |
| R3 | Évolution des écarts flux × historique (`ecart_temp_historique_c`, `ecart_humidite_air_historique_pct`) | `indicateurs_temps_reel` | `(region, window_start desc)` |
| R4 | Indicateurs batch : température mensuelle, jours > 40 °C, cumul de pluie de l'hivernage | `indicateurs_batch` | `(granularity, region, date_ref desc)` |
| R5 | Contrôle de fraîcheur (`verify.sh` / `serving/fraicheur.sh`) | `indicateurs_temps_reel` | `(computed_at desc)` |

## 2. Schéma des collections (base `datapulse`)

### `indicateurs_temps_reel`
Un document par fenêtre glissante d'1 h (pas de 15 min) et par région (upsert idempotent via
`_id = "<region>_<window_start_iso>"`). Température, pluie et humidité de l'air viennent uniquement
des prévisions Open-Meteo ; l'humidité du sol et les alertes, des capteurs simulés.

```json
{
  "_id": "Ziguinchor_2026-12-04T15:00:00Z",
  "region": "Ziguinchor",
  "window_start": "2026-12-04T15:00:00Z",
  "window_end": "2026-12-04T16:00:00Z",
  "ts_derniere_prevision": "2026-12-04T15:30:00Z",
  "temp_actuelle_c": 34.0,
  "temp_max_1h_c": 35.0,
  "pluie_1h_mm": 1.5,
  "humidite_air_actuelle_pct": 38.0,
  "humidite_sol_moyenne": 0.127,
  "nb_alertes_secheresse": 1,
  "nb_evenements": 812,
  "temp_hist_moyenne_c": 30.0,
  "humidite_air_hist_moyenne_pct": 50.0,
  "ecart_temp_historique_c": 4.0,
  "ecart_humidite_air_historique_pct": -12.0,
  "statut_anomalie_climatique": "chaud_et_sec",
  "computed_at": "2026-12-04T15:31:05Z",
  "loaded_at": "2026-12-04T15:31:12Z"
}
```

`nb_evenements` est une mesure technique (débit du flux) utilisée par `verify.sh`, pas un indicateur.

### `resume_regions`
Un document par région administrative (14 documents au total, `_id = "<region>"`), mis à jour à chaque chargement temps réel pour afficher les cartes KPI et la carte du Sénégal en une seule requête `find()`.

### `indicateurs_batch`
Indicateurs 8 à 10, chargés depuis `gold.indicateurs_mensuels_region` (`granularity = "mensuel"` : température moyenne, jours > 40 °C) et `gold.indicateurs_hivernage` (`granularity = "hivernage"` : cumul de pluie de juin à octobre). `_id = "<region>_<granularity>_<date_ref>"`.
