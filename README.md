# bigdata_project — Les blocs de vote à l'Eurovision

Projet Big Data ECE (cours adaltas/ece-bigdata-2026-fall) : pipeline bronze → silver → gold sur Onyxia (Kubernetes, S3, Spark, Iceberg/Polaris, Trino).

**Question :** existe-t-il des « blocs de vote » à l'Eurovision, c'est-à-dire des paires de pays qui se donnent systématiquement plus de points que ce que mérite la chanson ? Comparaison jury vs télévote.

**Données :** votes et résultats de l'Eurovision 1975–2022, TidyTuesday 2022-05-17 (licence CC0), environ 2,7 Mo.

## Structure
- `src/` : code du pipeline
- `k8s/` : manifests Kubernetes
- `evidence/` : captures d'exécution

## Membres
- Membre 1 : Russo Raphael
- Membre 2 : Faugue Titouan
