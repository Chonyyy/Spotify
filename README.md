# Spotify distribuido: backend

Proyecto académico de sistemas distribuidos: la base de un reproductor de música sin servidor central. Los nodos se organizan en un anillo [Chord](https://es.wikipedia.org/wiki/Chord), se encuentran solos en la red y cada uno guarda sus propios datos de usuarios.

La interfaz web y la API de canciones están en [Spotify-front](https://github.com/Chonyyy/Spotify-front).

## Qué hace

- **Anillo Chord:** cada nodo obtiene su identificador con SHA-1 a partir de su IP (160 bits) y mantiene su sucesor, su predecesor y una tabla de dedos (*finger table*).
- **Descubrimiento automático:** los nodos se anuncian por multicast (`224.1.1.1:5000`) cada 10 segundos. Un nodo nuevo usa el primer anuncio que recibe para unirse al anillo.
- **Estabilización:** hilos en segundo plano corrigen sucesores y predecesores, actualizan la tabla de dedos y comprueban si el predecesor sigue activo.
- **Usuarios:** registro y consulta por HTTP, guardados en memoria.
- **Registros:** cada nodo escribe su actividad en un archivo `logs_for_<ip>.log`.

## Estructura

| Ruta | Contenido |
|---|---|
| `distribufy/app.py` | Punto de entrada: configura los logs, busca otros nodos e inicia el servidor |
| `distribufy/server/server.py` | Crea el nodo y lo une al anillo |
| `distribufy/server/handlers/chord_handler.py` | Nodo Chord, referencias remotas y servidor HTTP |
| `distribufy/server/handlers/user.py` | Modelo de usuario |
| `distribufy/server/utils/multicast.py` | Descubrimiento de nodos por multicast |
| `distribufy/server/utils/sync_utils.py` | Primer esbozo de la sincronización entre nodos |
| `visual/` | Primer prototipo de la interfaz |

## Cómo ejecutarlo

### Con Docker

```bash
cd distribufy
docker build -t distribufy .
docker run --rm distribufy
```

Ejecuta el último comando en varias terminales para tener varios nodos.

### Sin Docker

Necesitas Python 3.

```bash
cd distribufy
pip install -r requirements.txt
python app.py              # busca otro nodo en la red
python app.py 172.17.0.2   # se une a través de un nodo conocido
```

Cada nodo escucha en el puerto `8001` de su IP.

## API de un nodo

| Método | Ruta | Uso |
|---|---|---|
| `POST` | `/register` | Registra un usuario: `{"username": "...", "password": "..."}` |
| `GET` | `/get_user?username=...` | Devuelve un usuario guardado en ese nodo |
| `GET` | `/list_users` | Lista los usuarios de ese nodo |

Los nodos también usan entre sí `/find_successor`, `/find_predecessor`, `/get_successor`, `/get_predecessor`, `/notify`, `/check_predecessor` y `/closest_preceding_finger`.

## Estado y limitaciones

Es un prototipo con fines educativos, no está listo para producción:

- Cada usuario se guarda solo en el nodo que recibe el registro. Falta repartir los datos según la clave y replicarlos.
- Los datos viven en memoria y se pierden al cerrar el nodo.
- Las contraseñas se guardan y se devuelven sin cifrar, así que no uses contraseñas reales.
- La gestión de canciones y la autenticación están previstas, pero sin implementar.

## Autores

- María de Lourdes Choy Fernández ([Chonyyy](https://github.com/Chonyyy))
- [IronBeardX](https://github.com/IronBeardX)
