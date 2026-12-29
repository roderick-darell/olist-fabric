# Olist sur Microsoft Fabric

Plateforme e-commerce de bout en bout : trois ans d'historique, puis des commandes en direct avec alertes.
Réalisée par Roderick Tchinde, étudiant en Master Informatique à l'Université de Lille.

**État du projet :** phase 0 terminée. <!-- à mettre à jour à chaque phase -->

## Le problème

Une marketplace veut répondre à deux questions : comment évolue l'activité sur trois ans,
et que se passe-t-il en ce moment sur le site ?

## Architecture

- **Historique :** 9 fichiers CSV, pipeline Fabric, lakehouses bronze, silver et gold, modèle sémantique, Power BI
- **Direct :** site de démonstration, Eventstream, Eventhouse, tableau temps réel, alertes Activator

<!-- Phase 5 : ajouter ici la capture du pipeline
![Pipeline](docs/images/pipeline.png) -->

## Résultats

<!-- Phase 7 : tes 3 constats, chacun avec un chiffre et la décision que tu en tires -->
À venir.

## Données

- Source : [jeu de données public d'Olist](https://github.com/olist/work-at-olist-data), environ 100 000 commandes réelles et anonymisées de 2016 à 2018.
- Les dates sont décalées de 418 semaines pour couvrir 2024 à 2026. La date d'origine est conservée.
- Les commandes à partir de septembre 2026 sont **simulées** et portent `origine = 'simule'`.

## Organisation du dépôt

| Dossier | Contenu |
| --- | --- |
| `fabric/` | éléments synchronisés par Fabric : notebooks, pipelines, modèle, rapport |
| `notebooks/` | notebooks de départ, à importer dans Fabric |
| `boutique/` | site qui envoie les commandes en direct |
| `fonction/` | fonction Fabric qui envoie des commandes sur planification |
| `sql/`, `dax/`, `kql/` | vues SQL, mesures Power BI, requêtes temps réel |
| `docs/` | journal de bord |

## Lancer la boutique

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python boutique\app.py
```

Puis ouvrir http://127.0.0.1:5000. Sans clé Eventstream, le site écrit dans un fichier local.

## Limites

- Le flux 2027 est simulé : il montre que la plateforme fonctionne, pas l'évolution d'un vrai marché.
- 2024 ne contient que 329 commandes et ne se compare pas aux autres années.
