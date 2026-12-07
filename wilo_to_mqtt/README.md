# Wilo to MQTT

## Historique du prototype 0.1.0

App locale Home Assistant OS. Copier le dossier dans /addons puis actualiser le magasin des apps locales. Ne pas démarrer avant raccordement et vérification que le module ne modifie pas le fonctionnement local de la pompe. Démarrage manuel uniquement. MQTT Supervisor requis.
Source constructeur : https://wilo.cdn.mediamid.com/cdndoc/wilo54872/350003/wilo54872.pdf
Le constructeur prescrit un test de lecture du registre input 700 puis 701 si décalage. Adresse esclave 1 à confirmer, paramètre A=5 (9600), C=6 (8E1). Le module peut désactiver le menu local par défaut : vérifier le comportement de la pompe après insertion, avant démarrage. Aucun registre de commande implémenté.
Cette version publie uniquement le registre de diagnostic brut et les erreurs consécutives. Les registres physiques, unités, calculs thermiques et intégration IA seront ajoutés après validation de la table spécifique et essais. Ne pas interpréter le registre 700 comme une mesure physique. Pas de test matériel effectué.

## 0.1.9 — preuve d’acquisition du débit

Après chaque lecture valide du débit estimé (FC4, registre 2), le pont publie
un état JSON compact sur `wilo/circuit_c/flow_proof` en QoS 1, sans rétention.
Le champ `value` contient le débit en m³/h, `acquired_at` l’heure UTC de lecture
(suffixe `Z`), `session` un identifiant unique du processus et `sequence` le
numéro d’acquisition dans cette session, à partir de 1. Une nouvelle lecture
du même débit incrémente le numéro. Une reconnexion MQTT conserve la session
et une livraison en double conserve le couple `(session, sequence)`.

La découverte MQTT propose le capteur texte de diagnostic
`sensor.wilo_circuit_c_preuve_debit`, avec la disponibilité et le délai
d’expiration du débit scalaire. Une erreur de lecture ou une valeur sentinelle
ne produit aucune preuve. Le producteur réutilise la lecture existante.
