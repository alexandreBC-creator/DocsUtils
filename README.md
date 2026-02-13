# Confluent REST Proxy - Guia Rápido

## Visão Geral

O Confluent REST Proxy permite produzir e consumir mensagens do Kafka usando simples requisições HTTP. Este guia cobre os casos de uso mais comuns.

---

## 1. Produzir Mensagens

### 1.1 Produzir Mensagens em JSON

**Endpoint:** `POST /topics/{nome_do_topico}`

**Headers:**
- `Content-Type: application/vnd.kafka.json.v2+json`
- `Accept: application/vnd.kafka.v2+json`

**Exemplo:**

```bash
curl -X POST \
  http://localhost:8082/topics/meu-topico \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  -H 'Accept: application/vnd.kafka.v2+json' \
  -d '{
    "records": [
      {
        "key": "chave1",
        "value": {"nome": "João", "idade": 30}
      },
      {
        "key": "chave2",
        "value": {"nome": "Maria", "idade": 25}
      }
    ]
  }'
```

**Resposta:**

```json
{
  "offsets": [
    {
      "partition": 0,
      "offset": 100
    },
    {
      "partition": 0,
      "offset": 101
    }
  ],
  "key_schema_id": null,
  "value_schema_id": null
}
```

### 1.2 Produzir Mensagens Binárias

**Headers:**
- `Content-Type: application/vnd.kafka.binary.v2+json`

**Exemplo:**

```bash
curl -X POST \
  http://localhost:8082/topics/meu-topico \
  -H 'Content-Type: application/vnd.kafka.binary.v2+json' \
  -H 'Accept: application/vnd.kafka.v2+json' \
  -d '{
    "records": [
      {
        "key": "a2V5",
        "value": "bWVuc2FnZW0gZW0gYmFzZTY0"
      }
    ]
  }'
```

> **Nota:** Dados binários devem estar em Base64.

### 1.3 Produzir em uma Partição Específica

**Endpoint:** `POST /topics/{nome_do_topico}/partitions/{partition_id}`

```bash
curl -X POST \
  http://localhost:8082/topics/meu-topico/partitions/0 \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  -d '{
    "records": [
      {
        "value": {"mensagem": "vai para partição 0"}
      }
    ]
  }'
```

---

## 2. Consumir Mensagens

### 2.1 Criar um Consumidor

**Endpoint:** `POST /consumers/{grupo_consumidor}`

**Exemplo:**

```bash
curl -X POST \
  http://localhost:8082/consumers/meu-grupo \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{
    "name": "meu-consumidor",
    "format": "json",
    "auto.offset.reset": "earliest",
    "auto.commit.enable": "false"
  }'
```

**Resposta:**

```json
{
  "instance_id": "meu-consumidor",
  "base_uri": "http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor"
}
```

> **Importante:** Guarde o `base_uri` - ele será usado nas próximas requisições!

### 2.2 Inscrever-se em Tópicos

**Endpoint:** `POST /consumers/{grupo}/instances/{consumidor}/subscription`

```bash
curl -X POST \
  http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor/subscription \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{
    "topics": ["meu-topico"]
  }'
```

**Resposta:** `204 No Content`

### 2.3 Consumir Mensagens

**Endpoint:** `GET /consumers/{grupo}/instances/{consumidor}/records`

```bash
curl -X GET \
  http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor/records \
  -H 'Accept: application/vnd.kafka.json.v2+json'
```

**Resposta:**

```json
[
  {
    "topic": "meu-topico",
    "key": "chave1",
    "value": {"nome": "João", "idade": 30},
    "partition": 0,
    "offset": 100
  },
  {
    "topic": "meu-topico",
    "key": "chave2",
    "value": {"nome": "Maria", "idade": 25},
    "partition": 0,
    "offset": 101
  }
]
```

### 2.4 Fazer Commit de Offsets

**Endpoint:** `POST /consumers/{grupo}/instances/{consumidor}/offsets`

```bash
# Commit automático de todos os offsets lidos
curl -X POST \
  http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor/offsets \
  -H 'Content-Type: application/vnd.kafka.v2+json'
```

**Ou commit de offsets específicos:**

```bash
curl -X POST \
  http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor/offsets \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{
    "offsets": [
      {
        "topic": "meu-topico",
        "partition": 0,
        "offset": 101
      }
    ]
  }'
```

### 2.5 Deletar o Consumidor

**Endpoint:** `DELETE /consumers/{grupo}/instances/{consumidor}`

```bash
curl -X DELETE \
  http://localhost:8082/consumers/meu-grupo/instances/meu-consumidor \
  -H 'Content-Type: application/vnd.kafka.v2+json'
```

**Resposta:** `204 No Content`

---

## 3. Fluxo Completo de Consumo

```bash
# 1. Criar consumidor
curl -X POST http://localhost:8082/consumers/meu-grupo \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{"name": "consumidor-1", "format": "json", "auto.offset.reset": "earliest"}'

# 2. Inscrever em tópico
curl -X POST http://localhost:8082/consumers/meu-grupo/instances/consumidor-1/subscription \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  -d '{"topics": ["meu-topico"]}'

# 3. Consumir mensagens (pode repetir várias vezes)
curl -X GET http://localhost:8082/consumers/meu-grupo/instances/consumidor-1/records \
  -H 'Accept: application/vnd.kafka.json.v2+json'

# 4. Fazer commit
curl -X POST http://localhost:8082/consumers/meu-grupo/instances/consumidor-1/offsets \
  -H 'Content-Type: application/vnd.kafka.v2+json'

# 5. Deletar consumidor
curl -X DELETE http://localhost:8082/consumers/meu-grupo/instances/consumidor-1 \
  -H 'Content-Type: application/vnd.kafka.v2+json'
```

---

## 4. Formatos Suportados

| Formato | Content-Type | Uso |
|---------|-------------|-----|
| **JSON** | `application/vnd.kafka.json.v2+json` | Dados JSON nativos |
| **Binary** | `application/vnd.kafka.binary.v2+json` | Dados binários (Base64) |
| **Avro** | `application/vnd.kafka.avro.v2+json` | Dados com schema Avro |
| **Protobuf** | `application/vnd.kafka.protobuf.v2+json` | Dados com schema Protobuf |
| **JSON Schema** | `application/vnd.kafka.jsonschema.v2+json` | Dados com JSON Schema |

---

## 5. Códigos de Erro Comuns

| Código | Descrição |
|--------|-----------|
| **404** | Tópico ou consumidor não encontrado |
| **409** | Consumidor já existe com esse nome |
| **422** | Payload inválido ou configuração incorreta |
| **500** | Erro interno do Kafka |

---

## 6. Dicas Importantes

1. **Consumidores são stateful**: Sempre use o `base_uri` retornado na criação
2. **Delete consumidores**: Sempre delete consumidores quando terminar de usar
3. **Timeout**: Por padrão, o GET de records pode retornar vazio se não houver mensagens disponíveis
4. **Auto-commit**: Se `auto.commit.enable: true`, não precisa fazer commit manual
5. **Formato consistente**: Use o mesmo formato na criação do consumidor e no Accept header

---

## 7. Exemplo Python

```python
import requests
import json

BASE_URL = "http://localhost:8082"

# Produzir mensagem
def produzir_mensagem(topico, mensagens):
    url = f"{BASE_URL}/topics/{topico}"
    headers = {
        "Content-Type": "application/vnd.kafka.json.v2+json",
        "Accept": "application/vnd.kafka.v2+json"
    }
    payload = {"records": mensagens}
    response = requests.post(url, headers=headers, json=payload)
    return response.json()

# Criar consumidor
def criar_consumidor(grupo):
    url = f"{BASE_URL}/consumers/{grupo}"
    headers = {"Content-Type": "application/vnd.kafka.v2+json"}
    payload = {
        "name": f"consumidor-{grupo}",
        "format": "json",
        "auto.offset.reset": "earliest"
    }
    response = requests.post(url, headers=headers, json=payload)
    return response.json()

# Inscrever em tópico
def inscrever_topico(base_uri, topicos):
    url = f"{base_uri}/subscription"
    headers = {"Content-Type": "application/vnd.kafka.v2+json"}
    payload = {"topics": topicos}
    requests.post(url, headers=headers, json=payload)

# Consumir mensagens
def consumir_mensagens(base_uri):
    url = f"{base_uri}/records"
    headers = {"Accept": "application/vnd.kafka.json.v2+json"}
    response = requests.get(url, headers=headers)
    return response.json()

# Deletar consumidor
def deletar_consumidor(base_uri):
    headers = {"Content-Type": "application/vnd.kafka.v2+json"}
    requests.delete(base_uri, headers=headers)

# Exemplo de uso
if __name__ == "__main__":
    # Produzir
    produzir_mensagem("meu-topico", [
        {"value": {"nome": "João", "idade": 30}},
        {"value": {"nome": "Maria", "idade": 25}}
    ])
    
    # Consumir
    consumidor = criar_consumidor("meu-grupo")
    base_uri = consumidor["base_uri"]
    
    inscrever_topico(base_uri, ["meu-topico"])
    mensagens = consumir_mensagens(base_uri)
    
    print(json.dumps(mensagens, indent=2))
    
    deletar_consumidor(base_uri)
```

---

**Documentação completa:** https://docs.confluent.io/platform/current/kafka-rest/api.html
