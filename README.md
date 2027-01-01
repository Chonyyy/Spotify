# Spotify distribuido: backend

Reproductor de música distribuido, hecho como proyecto académico de sistemas distribuidos. Las canciones se dividen en partes que se reparten y se replican entre varios nodos, sin un servidor central. Si se cae un nodo, los demás siguen sirviendo la música.

La interfaz web está en [Spotify-front](https://github.com/Chonyyy/Spotify-front).

## Qué hace

- **Anillos Chord:** los nodos de cada servicio forman un anillo. Cada dato se guarda en el nodo que le toca según su clave SHA-1 de 160 bits.
- **Réplicas:** cada dato se copia también en los dos nodos siguientes del anillo.
- **Elección de líder:** cada grupo de nodos elige un líder, y elige otro si el actual deja de responder.
- **Descubrimiento automático:** los líderes se anuncian por multicast y los nodos nuevos se unen solos.
- **Transferencia por partes:** las canciones viajan por UDP en partes de hasta 50 KB.

## Arquitectura

| Servicio | Rol | Qué guarda o hace |
|---|---|---|
| Gateway | `gateway` | Recibe las peticiones y las dirige a los otros servicios |
| Música | `music_service` | Datos de las canciones: título, artista, álbum y género |
| Almacenamiento | `storage_service` | Las partes de cada canción |

Todos los nodos escuchan en el puerto `8001`.

## Estructura

| Ruta | Contenido |
|---|---|
| `distribufy/app.py` | Punto de entrada: recibe el rol del nodo |
| `distribufy/services/common/` | Nodo Chord, réplicas, elección de líder, multicast y base de datos en JSON |
| `distribufy/services/gateway/` | Gateway |
| `distribufy/services/music_service/` | Servicio de música |
| `distribufy/services/storage_service/` | Servicio de almacenamiento |
| `distribufy/testing/` | Comandos y scripts de prueba |

## Cómo ejecutarlo

Necesitas Docker.

1. Crea la imagen y la red:

   ```bash
   cd distribufy
   mkdir -p databases
   docker build -t distribufy .
   docker network create --subnet 172.20.0.0/16 distribunet
   ```

2. Inicia los nodos uno por uno. Espera a que cada uno responda antes de iniciar el siguiente, porque dos nodos que arrancan a la vez pueden quedarse esperándose. El primero puede tardar cerca de un minuto.

   ```bash
   docker run -d --name sto1 --network distribunet --ip 172.20.240.8  -v "$(pwd)":/app distribufy python app.py storage_service
   docker run -d --name sto2 --network distribunet --ip 172.20.240.10 -v "$(pwd)":/app distribufy python app.py storage_service
   docker run -d --name sto3 --network distribunet --ip 172.20.240.16 -v "$(pwd)":/app distribufy python app.py storage_service

   docker run -d --name mus1 --network distribunet --ip 172.20.240.2 -v "$(pwd)":/app distribufy python app.py music_service
   docker run -d --name mus2 --network distribunet --ip 172.20.240.4 -v "$(pwd)":/app distribufy python app.py music_service
   docker run -d --name mus3 --network distribunet --ip 172.20.240.6 -v "$(pwd)":/app distribufy python app.py music_service

   docker run -d --name gw1 --network distribunet --ip 172.20.240.12 -p 8001:8001 -v "$(pwd)":/app distribufy python app.py gateway
   docker run -d --name gw2 --network distribunet --ip 172.20.240.14 -p 8002:8001 -v "$(pwd)":/app distribufy python app.py gateway
   ```

   Para saber si un nodo ya responde, cambia el nombre y la IP en este comando:

   ```bash
   docker exec sto1 python -c "import requests; print(requests.get('http://172.20.240.8:8001/ping').text)"
   ```

3. Inicia la interfaz siguiendo el README de [Spotify-front](https://github.com/Chonyyy/Spotify-front).

## API del gateway

| Método | Ruta | Uso |
|---|---|---|
| `GET` | `/gw/get-songs` | Lista las canciones |
| `GET` | `/gw/gateway-nodes` | Lista los gateways conocidos |
| `POST` | `/gw/store-song-file` | Prepara la subida de una canción |
| `POST` | `/gw/get-song-file` | Prepara la descarga de una canción |
| `POST` | `/gw/get-songs-by-title` | Busca por título |
| `POST` | `/gw/get-songs-by-artist` | Busca por artista |
| `POST` | `/gw/get-songs-by-genre` | Busca por género |

Hay más ejemplos en `distribufy/testing/testing_commands.md`.

## Estado y limitaciones

Es un prototipo con fines educativos.

- Las búsquedas por título, artista y género fallan cuando hay más de un nodo de música.
- Cada nodo usa mucha CPU mientras espera, por un bucle vacío en `server.py`.
- Los archivos `docker-compose` están desactualizados. Usa los comandos de arriba.
- No hay autenticación ni cifrado.

## Autores

- María de Lourdes Choy Fernández ([Chonyyy](https://github.com/Chonyyy))
- Alejandro Yero Valdes ([IronBeardX](https://github.com/IronBeardX))
