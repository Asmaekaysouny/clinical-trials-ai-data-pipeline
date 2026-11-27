# Étape 1 — Cadrage du besoin

> Chiffres issus de l'API ClinicalTrials.gov, relevés le 27/11/2026.

---

## 1. Contexte métier et question analytique

### Contexte

Une **agence publique de santé** (fictive) doit anticiper l'arrivée des outils d'intelligence artificielle dans les hôpitaux : aide au diagnostic, analyse d'images médicales, outils d'aide à la décision, assistants pour soignants… Pour préparer ses futures recommandations et procédures d'autorisation, elle a besoin de savoir **quelles technologies sont testées, dans quelles spécialités, dans quels pays et à quel stade**.

Aujourd'hui, ce suivi se fait **à la main** sur le site ClinicalTrials.gov. Or le nombre d'essais cliniques utilisant l'IA explose :

| Année | Nouveaux essais IA |
|---|---:|
| 2018 | 120 |
| 2019 | 235 |
| 2020 | 419 |
| 2021 | 528 |
| 2022 | 662 |
| 2023 | 796 |
| 2024 | 1 076 |
| 2025 | 1 226 |
| 2026 (au 27/11) | **1 777** |

*(essais dont la première publication date de l'année indiquée)*

Le nombre de nouveaux essais a été **multiplié par près de 15 en 8 ans**. Un suivi manuel n'est plus tenable : l'agence a besoin d'un **pipeline automatisé** qui collecte, contrôle et historise ces essais chaque jour.

### Question analytique

> **Comment évoluent les essais cliniques utilisant l'intelligence artificielle dans le monde : combien de nouveaux essais chaque mois, dans quelles spécialités médicales, dans quels pays, et à quel stade d'avancement ?**

### Indicateurs visés

- nombre de nouveaux essais IA par mois et tendance ;
- répartition par spécialité ou pathologie (cancer, cardiologie, ophtalmologie…) ;
- répartition par pays ;
- répartition par statut (en recrutement, terminé…) et par phase ;
- répartition par type de promoteur (industrie, hôpital, université…) ;
- changements de statut récents (essais qui ouvrent, se terminent, s'arrêtent).

### Périmètre

- **Géographie :** monde entier.
- **Sélection :** essais mentionnant au moins l'un des mots-clés `"artificial intelligence"`, `"machine learning"` ou `"deep learning"`.
- **Volume :** **6 982 essais** au 27/11/2026.

---

## 2. Description de la source

| Caractéristique | Description |
|---|---|
| **Source** | ClinicalTrials.gov, registre public des essais cliniques géré par la National Library of Medicine (États-Unis) |
| **Accès** | API REST publique v2, **sans authentification** : `https://clinicaltrials.gov/api/v2/studies` |
| **Format** | JSON imbriqué. Chaque essai contient des modules : `identificationModule`, `statusModule`, `designModule`, `conditionsModule`, `sponsorCollaboratorsModule`, `contactsLocationsModule`… |
| **Identifiant** | `NCTId` (ex. `NCT07959458`) : unique, stable et toujours présent |
| **Fréquence de mise à jour** | Quotidienne, **les jours ouvrés uniquement** : 31 essais IA mis à jour le mercredi 25/11, **0** le samedi 22/11 |
| **Volume total** | 6 982 essais IA |
| **Volume des changements** | **437 essais mis à jour** en 4 semaines (27/10 → 23/11), soit **≈ 22 par jour ouvré**, dont **179 nouveaux essais** (≈ 9 par jour ouvré) |
| **Taille d'un essai** | ≈ **13 Ko** en moyenne, **211 Ko** au maximum (échantillon de 1 000 essais) |

### Fonctionnement de l'API

- **Recherche par mots-clés :** paramètre `query.term`.
- **Pagination :** les résultats arrivent par pages (`pageSize`, 1 000 maximum). Chaque réponse contient un `nextPageToken` à renvoyer pour obtenir la page suivante. Le chargement complet tient en **7 pages** (une page de 1 000 essais ≈ 12 Mo, téléchargée en ≈ 2 s).
- **Extraction incrémentale :** filtre `filter.advanced=AREA[LastUpdatePostDate]RANGE[date_debut,date_fin]` pour ne récupérer que les essais modifiés sur une période.
- **Sélection des champs :** paramètre `fields` pour ne récupérer que les champs utiles et alléger les réponses.
- **Comptage :** `countTotal=true` renvoie le nombre total de résultats.

### Limites de la source

| Limite | Détail | Impact pour le projet |
|---|---|---|
| **Bruit des mots-clés** | Un mot-clé peut apparaître n'importe où dans la fiche, même de façon secondaire. Exemple : un essai sur l'activité physique d'enseignants remonte dans les résultats | Une partie des essais collectés est hors sujet. Nous l'assumons comme une limite du projet : la sélection repose uniquement sur les mots-clés |
| **Données déclaratives** | Saisies par les promoteurs, pas toujours tenues à jour : **1 279 essais** (18 %) ont un statut `UNKNOWN` | Contrôles qualité nécessaires |
| **Champs manquants** | Sur 1 000 essais : 114 sans lieu, 17 sans nombre de participants, 577 sans phase (normal pour les études observationnelles) | Contrat de données avec des champs obligatoires ou facultatifs |
| **Dates partielles** | 6 % des dates de début sont au format `AAAA-MM`, sans le jour | Normalisation des dates |
| **Listes imbriquées** | Un essai peut porter sur plusieurs pathologies et se dérouler dans plusieurs pays | Choix de représentation dans les messages |
| **Pas de suppression** | Un essai retiré passe au statut `WITHDRAWN`, il ne disparaît pas | Pas besoin de gérer des suppressions |
| **Mode pull uniquement** | Aucun webhook ni notification : il faut interroger l'API | Planification nécessaire |
| **Limite d'appels** | Non publiée officiellement. ≈ 50 requêtes/minute selon des sources communautaires, erreur `429` en cas d'excès | Ralentir les appels, réessayer avec un délai croissant |
| **Langue** | Données en anglais | Pas d'impact technique |

### Répartition actuelle des essais IA

| Statut | Nombre |
|---|---|
| Terminés (`COMPLETED`) | 2 134 |
| En recrutement (`RECRUITING`) | 1 681 |
| Statut inconnu (`UNKNOWN`) | 1 279 |
| Pas encore ouverts (`NOT_YET_RECRUITING`) | 1 060 |
| Actifs, recrutement terminé (`ACTIVE_NOT_RECRUITING`) | 435 |
| Arrêtés (`TERMINATED`) | 88 |
| Retirés (`WITHDRAWN`) | 86 |

- **Type d'étude :** 3 954 observationnelles, 3 027 interventionnelles.
- **Résultats publiés :** seulement **176 essais** sur 6 982.
- **Principaux pays :** Chine (1 459), États-Unis (1 278), France (371).

---

## 3. Caractérisation : les 3V

| V | Constat | Conséquence pour le pipeline |
|---|---|---|
| **Volume** | **Faible à modéré** : 6 982 essais au départ (≈ 90 Mo de JSON brut, 7 pages d'API), puis ≈ 22 essais modifiés par jour ouvré | Pas besoin d'outils Big Data distribués : un seul broker Kafka et Airflow en mode standalone suffisent |
| **Vélocité** | **Faible** : la source n'est rafraîchie qu'une fois par jour ouvré, et rien ne bouge le week-end | Le temps réel n'apporterait rien : une exécution **quotidienne** suffit |
| **Variété** | **Élevée** : JSON semi-structuré et imbriqué, listes de longueur variable (pays, pathologies, phases), champs optionnels, dates partielles, statuts codés | Il faut un **contrat de données**, une **normalisation** (aplatissement, dates, pays) et une **validation** avec mise à l'écart des messages invalides (DLQ) |

**Point clé :** les données sont **modifiées** au fil du temps, pas seulement ajoutées. Un même essai (même `NCTId`) peut revenir plusieurs fois, par exemple quand son statut passe de « en recrutement » à « terminé ». La **déduplication** (on garde la version la plus récente) et l'**idempotence** (relancer le pipeline ne crée pas de doublons) sont donc essentielles.

---

## 4. Choix du pattern d'ingestion

### Pattern retenu

> **Batch incrémental quotidien en mode pull**, précédé d'un **chargement initial complet** (*backfill*) lors de la première exécution.

### Justification

| Argument | Constat |
|---|---|
| **La source est rafraîchie une fois par jour ouvré** | L'interroger plus souvent ne ramènerait rien de nouveau → pas de streaming ni de micro-batch |
| **La source ne fonctionne qu'en pull** | Aucun webhook ni flux : on doit aller chercher les données à intervalle régulier |
| **La source permet de filtrer les changements** (`LastUpdatePostDate`) | Inutile de tout recharger chaque jour : on ne récupère que les essais modifiés → **incrémental** |
| **Les volumes quotidiens sont faibles** (≈ 22 essais) | Une exécution prend quelques secondes et reste très loin de la limite d'appels |
| **Le premier chargement reste léger** (6 982 essais, 7 pages) | Le backfill peut se faire en une seule exécution |

### Patterns écartés

| Pattern | Pourquoi il est écarté |
|---|---|
| Batch complet quotidien | Recharger 6 982 essais chaque jour pour ≈ 22 changements : gaspillage d'appels, et risque d'atteindre la limite de l'API |
| Micro-batch ou streaming | La source ne change qu'une fois par jour : aucune donnée plus fraîche à gagner |

### Fonctionnement de l'incrémental

1. Le pipeline mémorise la date de la dernière extraction réussie (le *watermark*).
2. À chaque exécution, il demande les essais mis à jour depuis cette date, **moins un jour de marge**. Ce chevauchement volontaire évite de rater des essais si une exécution a échoué ou si la source a publié en retard.
3. Les doublons créés par ce chevauchement sont éliminés grâce à l'identifiant `NCTId` (déduplication à l'étape 5).
4. Le watermark n'avance **qu'en cas de succès** : si une exécution échoue, la suivante reprend au même point.

### Pourquoi Kafka dans un pipeline batch ?

- **Découplage :** l'extraction (connecteur) et le traitement (validation, stockage) sont indépendants. L'un peut tomber en panne sans bloquer l'autre.
- **Rejeu :** les messages restent stockés dans Kafka. Si la validation ou le stockage échoue, on peut **relire les messages** sans réinterroger l'API.
- **DLQ :** les messages invalides sont isolés dans un topic dédié, avec la raison du rejet, sans être perdus.
- **Évolutivité :** si demain on ajoute une deuxième source (par exemple le registre européen des essais), elle pourra alimenter les mêmes topics.

---

## 5. Schéma d'architecture

```mermaid
flowchart LR
    API[(ClinicalTrials.gov<br/>API v2)]

    subgraph AIRFLOW["Airflow : DAG quotidien (jours ouvrés)"]
        direction LR
        T1[1. Extraction<br/>connecteur] --> T2[2. Publication<br/>Kafka]
        T2 --> T3[3. Validation<br/>et normalisation]
        T3 --> T4[4. Chargement<br/>sans doublons]
        T4 --> T5[5. Bilan<br/>métriques]
    end

    subgraph KAFKA["Kafka"]
        RAW[topic<br/>essais bruts]
        VALID[topic<br/>essais valides]
        DLQ[topic DLQ<br/>essais rejetés]
    end

    API -- "requêtes HTTP paginées<br/>incrémental + reprises" --> T1
    T2 --> RAW
    RAW --> T3
    T3 -- valides --> VALID
    T3 -- invalides --> DLQ
    VALID --> T4
    T4 --> OUT[(PostgreSQL<br/>table des essais IA)]
    WM[(Watermark<br/>dernière extraction)] <--> T1
```

### Composants

| Composant | Rôle | Outil |
|---|---|---|
| Source | Fournit les essais cliniques | API ClinicalTrials.gov v2 |
| Connecteur | Interroge l'API (pagination, incrémental, reprises) et transforme chaque essai en message | Python |
| Transport | Transporte les messages entre les étapes, permet le rejeu, isole les rejets | Kafka (KRaft, 1 broker) |
| Validation | Vérifie chaque message selon le contrat de données, normalise, déduplique | Python + JSON Schema |
| Stockage | Stocke les essais propres et dédupliqués, une ligne par essai | PostgreSQL |
| Orchestration | Lance et enchaîne les étapes chaque jour, gère les reprises | Airflow 2.10 |
| Supervision | Suit le pipeline | Kafka UI, logs Airflow |

### Infrastructure existante (`docker-compose.yml`)

| Service | Accès |
|---|---|
| Kafka 7.7.1 (mode KRaft, sans Zookeeper) | `localhost:9092` |
| Kafka UI | http://localhost:8081 |
| Airflow 2.10.5 (standalone) | http://localhost:8080 |
