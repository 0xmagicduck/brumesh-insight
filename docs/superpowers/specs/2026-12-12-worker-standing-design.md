# Suivi de fiabilité des workers (détection de workers défectueux ou malveillants)

## Intention
Détecter les workers communautaires défectueux ou malveillants. Aujourd'hui `Distributor.verify`
recalcule des cellules tirées au hasard, mais ne garde aucune trace de l'écart : un worker qui
dérive ou triche sur peu de cellules n'est vu que par un compteur `strikes` sans contexte.

## Objectifs / non-objectifs
- Objectif : un état par worker (`nouveau`, `fiable`, `suspect`) calculé sur l'historique des
  contrôles, visible dans `/admin`, avec contrôle intégral des tuiles d'un `suspect`.
- Non-objectifs : suspension automatique (retirée en #63, reste une décision `/admin`) ; quorum
  entre workers ; réplication des tuiles (voir Approches).
- Anti-objectif : pénaliser les écarts FP32 légitimes d'un GPU honnête (< `TOLERANCE`).

## Approches
- A. Quorum systématique : capacité divisée par 2-3, collusion possible. Écartée.
- B. Audit croisé + score (choisie) : score sur l'historique du recalcul coordinateur.
- C. Quorum pour les seuls non fiables : plus tard.
- **Écart avec B discuté** : l'audit pair-à-pair (5 % des tuiles dupliquées) est **retiré de la
  v1**. Le coordinateur recalcule déjà avec FP64/référence, arbitre plus fort qu'un pair ; la
  duplication demande des jobs jumeaux (claim, expiration, crédit) pour un gain faible. À
  reprendre si la triche sur peu de cellules passe les contrôles par échantillon.

## Conception
- Table `checks(worker, at, job, cells, bad, maxdev)` ajoutée à `SCHEMA` (CREATE IF NOT EXISTS).
  Une ligne par tuile contrôlée, écrite dans `Store.verdicts`.
- `Distributor.verify` calcule, par tuile, cellules contrôlées, cellules hors `TOLERANCE` et écart
  maximal, et les passe à `verdicts` (paramètre optionnel, compatible avec les appels existants).
- État (`Store.reliability`) : `nouveau` si `verified < FULL_CHECKS` ; `suspect` si une des 20
  dernières tuiles contrôlées a un écart > 10 × `TOLERANCE` (valeur aberrante) ou si 2 tuiles
  ou plus sont rejetées sur les 20 ; il redevient `fiable` après 10 tuiles consécutives
  contrôlées intégralement et propres ; sinon `fiable`.
- `submitted()` renvoie l'état ; `verify` contrôle intégralement les tuiles de `nouveau` et `suspect`.
- `dashboard()` expose l'état et le pire écart récent ; `compute-admin.js` affiche un badge.
- Tests : unitaires sur `standing` (honnête avec écarts FP32, aberrant, rétablissement) et sur
  `verify` (suspect → contrôle intégral).

## Laissé au réalisateur
Taille exacte des fenêtres (20/10), libellés français du badge (`fr.json` si chaîne de
tableau de bord), purge de `checks` (garder 200 lignes par worker).
