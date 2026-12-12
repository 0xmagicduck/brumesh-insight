# BeMeshLink sur le serveur maison

Le serveur maison exécute la collecte, l’analyse nationale, l’API et les traitements de scan. Le connecteur Cloudflare Tunnel rejoint Caddy sur `127.0.0.1:8780`. La carte nationale, les API et le visualiseur de scan sont servis sur `https://bemeshlink.app`. Les observateurs MeshCore peuvent utiliser `wss://mqtt.bemeshlink.app/mqtt` lorsque ce nom est publié par le tunnel.

PostgreSQL géré chez DigitalOcean conserve les paquets, les historiques régionaux, les sessions de wardriving, les abonnements Web Push, les observations privées et les métadonnées de scan. Les rapports publiés et les données de démarrage sont dans le Space privé sous `home/`. Les photos et les reconstructions utilisent le Space du pilote. Le conteneur utilise des `tmpfs` pour les fichiers de travail et récupère les rapports depuis Spaces au redémarrage. Le répertoire de configuration de l’hôte contient le code de lancement et les identifiants des services.

## Construire et démarrer

Construisez l’image de la version à déployer sur le serveur maison.

```sh
docker build --target home -t bemeshlink-home:2.39.0 -f deploy/doks/Dockerfile .
BRUMESH_MODAL_APP=bemeshlink-analysis-2-37-0 modal deploy deploy/digitalocean/modal_learned.py
BRUMESH_SCAN_APP=bemeshlink-scan-2-37-0 modal deploy deploy/digitalocean/modal_scan.py
```

Le lanceur lit `runtime.env`, `config.json`, `pg-ca.crt`, `broker/{acl,passwd}` et `vapid/vapid.pem` sous `~/.local/share/brumesh-home`. `runtime.env` contient les variables existantes d’API, de scan, de Mosquitto, de Spaces et de Modal, ainsi que `MESHINSIGHT_POSTGRES_DSN`. Configurez `sslmode=verify-full` et `sslrootcert=/etc/brumesh/pg-ca.crt` dans cette chaîne. Ouvrez le pare-feu de la base à l’IPv4 publique de l’origine. Les fichiers montés dans le conteneur doivent pouvoir être lus par son UID 10001, dans un répertoire privé de l’hôte.

Le calcul national utilise les processeurs logiques de l’hôte et le GPU NVIDIA via NVIDIA Container Toolkit. `BRUMESH_HOME_WORKERS` fixe le nombre de processus et de fils de calcul radio. `BRUMESH_HOME_GPU=0` permet le démarrage sur un hôte sans GPU. Modal calcule le planificateur pendant les diagnostics d’observateurs. Le planificateur repart sur le serveur en cas d’échec de Modal. `BRUMESH_HOME_PLANNER_REMOTE=` force le calcul local. `meta.compute.planner` indique le moteur distant et `meta.timings.report_observers` indique la durée des diagnostics exécutés en parallèle.

Démarrez `sh deploy/home/start.sh rehearsal` pour vérifier l’origine avec la base de répétition et sans lancer les tâches périodiques. Arrêtez cette instance avant de configurer la base de production et de lancer `sh deploy/home/start.sh`. Le connecteur `cloudflared` utilise le réseau hôte et son jeton de connecteur. La route web Cloudflare sert `bemeshlink.app` sur `http://127.0.0.1:8780`.

## Déploiement automatique

`.github/workflows/deploy.yml` se déclenche à chaque push sur `main` (et à la demande, via `workflow_dispatch`). Après la suite de tests, le job `deploy` s’exécute sur un runner GitHub auto-hébergé installé sur le serveur maison avec le libellé `brumesh-home`. Il construit l’image `home` étiquetée par le SHA, remplace le conteneur `brumesh-origin` avec `start.sh` puis exécute `python3 deploy/doks/smoke.py --home`. Le workflow échoue si ce contrôle échoue.

À configurer : installer le runner sous l’utilisateur qui possède `~/.local/share/brumesh-home` et qui peut utiliser Docker, avec les libellés `self-hosted`, `linux` et `brumesh-home`, puis créer l’environnement GitHub `production`. Aucun secret GitHub n’est nécessaire, les identifiants restent dans `runtime.env`. Le déploiement ne lance pas `modal deploy` : les applications Modal restent déployées à la main.

## Publier le broker MQTT via Cloudflare Tunnel

1. Dans le tunnel du serveur maison, ajoutez une **application publiée** `mqtt.bemeshlink.app` dans la zone `bemeshlink.app`, avec le chemin `^/mqtt$` et l’origine HTTP `http://127.0.0.1:8780`. L’en-tête HTTP Host peut être fixé à `bemeshlink.app` pour utiliser le point d’entrée MQTT de l’origine existante. La route crée l’alias DNS vers le tunnel. [Documentation Cloudflare](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/routing-to-tunnel/)
2. Les clients utilisent MQTT sur WebSocket TLS, avec l’URL `wss://mqtt.bemeshlink.app/mqtt` (port 443). Caddy transmet ce chemin à Mosquitto sur `127.0.0.1:9001`. Les clients authentifiés déjà configurés sur `wss://bemeshlink.app/mqtt` peuvent continuer à l’utiliser.
3. Dans les fichiers Mosquitto montés depuis `$BRUMESH_HOME_CONFIG/broker`, créez un compte de lecture pour le collecteur avec l’ACL `topic read meshcore/+/+/packets`. Donnez à chaque observateur public l’autorisation d’écrire sous son propre sujet `meshcore/<IATA>/<clé publique>/packets`. Le collecteur de paquets publics ne doit recevoir aucune autorisation de lecture sur `brumesh/private/#`.
4. Renseignez `MESHINSIGHT_MQTT_USER` et `MESHINSIGHT_MQTT_PASSWORD` dans le fichier privé `runtime.env`, puis redémarrez l’origine avec la nouvelle image. Le journal en direct affiche les réceptions CoreScope ainsi qu’un jour de réceptions MQTT. Les analyses s’appuient sur le flux CoreScope.
5. Contrôlez l’abonnement et la première réception depuis l’onglet **Paquets**. Une réception MQTT affiche la source **MQTT**. L’adresse `https://mqtt.bemeshlink.app/` répond 404 et `/mqtt` attend une mise à niveau WebSocket.

## Importer puis basculer

1. Mettez PostgreSQL et le Space en place. Depuis DigitalOcean, exécutez `python deploy/home/import_postgres.py /srv/brumesh` avec `MESHINSIGHT_POSTGRES_DSN` pointant sur une base de répétition vide. L’import lit une transaction SQLite par fichier, vérifie son intégrité et compare les effectifs de chaque table après `COPY`. PostgreSQL valide tous les schémas ensemble.
2. Initialisez les objets `home/assets.tar.gz` et `home/be.tar.gz` depuis l’origine DOKS avec `deploy.home.artifacts.sync(..., upload=True)` et les identifiants Spaces. Vérifiez le rapport, les API, le tunnel et une analyse nationale dans l’environnement de répétition.
3. Suspendez les CronJobs DOKS, terminez les opérations actives et arrêtez les autres processus qui écrivent avant l’import final dans la base vide de production. Vérifiez la sauvegarde et conservez le volume source le temps de valider la bascule. Redémarrez l’origine maison avec le DSN de production et pointez les enregistrements Cloudflare vers le tunnel.
4. Exécutez `python deploy/doks/smoke.py --home` depuis l’extérieur. Vérifiez aussi l’avancement des collectes et des analyses et le fonctionnement du worker. Après validation, retirez le déploiement DOKS et sa règle d’accès temporaire dans le pare-feu PostgreSQL.

Les sites se rechargent depuis Spaces à chaque démarrage. Sur l’hôte, `docker exec brumesh-origin python deploy/home/run.py national` lance un calcul national et publie le résultat dans Spaces après réussite. `curl https://bemeshlink.app/healthz` contrôle le rapport national.
