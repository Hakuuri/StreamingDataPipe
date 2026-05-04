# FastAPI backend

## Chunking et indexation Elasticsearch

L'endpoint `POST /ask_question_on_pdf` decoupe maintenant le PDF en chunks, indexe ces chunks dans Elasticsearch, puis recupere les passages les plus pertinents avant d'appeler Ollama.

Variables utiles:

- `ELASTICSEARCH_URL` : adresse du cluster Elasticsearch, par defaut `http://localhost:9200`
- `ELASTICSEARCH_INDEX_PREFIX` : prefixe utilise pour les index temporaires, par defaut `pdf-chunks`

## Configuration Docker pour Ollama

Pour que le conteneur FastAPI appelle Ollama qui tourne sur l'hote:

```yaml
environment:
	OLLAMA_URL: http://host.docker.internal:11434/api/generate
extra_hosts:
	- "host.docker.internal:host-gateway"
```

Le backend utilise `OLLAMA_URL` directement pour l'appel de generation en streaming.

## Endpoint SSE

Endpoint: `POST /ask_question_on_pdf`

Ce endpoint renvoie un flux SSE avec le media type `text/event-stream`.

Le prompt transmis a Ollama est alimente par les chunks Elasticsearch les plus pertinents pour la question.

## Test en ligne de commande (stream visible)

Utiliser `-N` pour desactiver le buffering client et voir les tokens au fil de l'eau:

```bash
curl -N -X POST "http://127.0.0.1:8000/ask_question_on_pdf?question=tsef" \
	-H "accept: text/event-stream" \
	-H "Content-Type: multipart/form-data" \
	-F "file=@PPT réunion.pdf;type=application/pdf"
```

## Si le modele ne se charge pas

Si Ollama renvoie une erreur de type "Load failed" / "context canceled", charger le modele manuellement dans le conteneur Ollama:

```bash
ollama run ministral-3:3b
```

Puis relancer le test `curl`.

## Verification du modele disponible

```bash
curl http://localhost:11434/api/tags
```

Exemple de modele detecte:

- `ministral-3:3b`
