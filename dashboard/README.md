# C5 – Tableau de bord Metabase

- **Fichier exporté** : `dashboard/datapulse_t2_dashboard.json` (10 indicateurs, rafraîchissement toutes les **60 s**).
- **Source de données** : MongoDB (`mongodb:27017`, base `datapulse`, collections `resume_regions`, `indicateurs_temps_reel`, `indicateurs_batch`).
- **Accès** :
  - En local : `http://localhost:3000`
  - En ligne : `https://<domaine>/dashboard`
- **Compte correcteur (lecture seule)** : rôle non-administrateur (`is_superuser: false`), créé automatiquement via :
  ```bash
  python dashboard/export_metabase.py --create-grader
  ```
- **Rafraîchissement ≤ 60 s** : réglé à `60` secondes dans le tableau de bord Metabase (icône horloge → *1 minute*).
