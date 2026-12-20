# Résultats des modèles — prédiction de `DepDel15`

Prédiction **1 h avant le départ prévu**. Même découpage, mêmes poids et mêmes métriques pour tous les modèles :
train jusqu'à août 2024 (11 379 574 vols), validation sept.-oct. 2024 (1 188 336), test nov.-déc. 2024 (1 159 205).

**Règle de choix :** le meilleur modèle est choisi sur la **validation**. Le test sert seulement à donner le score final.

## 1. Sans météo (référence)

Modèles sauvegardés dans `models/sans_meteo/`.

| Modèle | Jeu | AUC-ROC | PR-AUC | Seuil | Précision | Rappel | F1 |
|---|---|---|---|---|---|---|---|
| Logistic Regression | validation | 0,7541 | 0,4268 | 0,46 | 0,425 | 0,467 | 0,445 |
| Random Forest | validation | 0,8026 | 0,6038 | 0,56 | 0,650 | 0,479 | 0,551 |
| **XGBoost** | validation | **0,8254** | **0,6448** | 0,60 | 0,679 | 0,508 | **0,581** |
| **XGBoost** | test | **0,8353** | **0,6913** | 0,60 | 0,664 | 0,565 | **0,610** |
| GBT | validation | 0,8166 | 0,6262 | 0,60 | 0,674 | 0,489 | 0,567 |
| GBT | test | 0,8269 | 0,6744 | 0,60 | 0,661 | 0,546 | 0,598 |

Réglages du GBT, choisis par validation croisée (3 parts, 18 combinaisons, 300 000 vols) : `maxDepth` 5, `maxIter` 100, `stepSize` 0,1.

Réglages de XGBoost : `max_depth` 10, `min_child_weight` 100, `learning_rate` 0,1, 232 arbres.

## 2. Avec météo (étape J)

Table `gold/features_ml_meteo` : 14 colonnes de météo en plus (vent, rafales, précipitations, visibilité, température et type de temps au départ et à l'arrivée). Prévisions Open-Meteo pour les 50 aéroports les plus fréquentés, soit 79 % des départs et 79 % des arrivées. Modèle dans `models/xgboost_meteo/`.

| Modèle | Jeu | AUC-ROC | PR-AUC | Seuil | Précision | Rappel | F1 |
|---|---|---|---|---|---|---|---|
| **XGBoost + météo** | validation | **0,8287** | **0,6478** | 0,61 | 0,685 | 0,507 | **0,583** |
| **XGBoost + météo** | test | **0,8395** | **0,6956** | 0,61 | 0,678 | 0,562 | **0,615** |

Réglages : `max_depth` 8, `min_child_weight` 100, `learning_rate` 0,1, 565 arbres.

## 3. Comparaison et choix

| | AUC validation | PR-AUC validation | F1 validation | AUC test |
|---|---|---|---|---|
| XGBoost sans météo | 0,8254 | 0,6448 | 0,581 | 0,8353 |
| XGBoost avec météo | **0,8287** | **0,6478** | **0,583** | **0,8395** |
| Écart | +0,0033 | +0,0030 | +0,002 | +0,0042 |

**Modèle retenu : XGBoost avec météo**, meilleur sur la validation. Le gain est faible mais présent sur toutes les métriques et confirmé sur le test.
Les 14 colonnes de météo pèsent 4 % de l'importance totale : l'effet cascade (retards précédents de l'avion, escale) reste de loin le facteur principal.
