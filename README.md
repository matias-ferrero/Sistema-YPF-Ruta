# Sistema YPF Ruta - Grupo RayonDeLaCabeza

YPF Ruta es un sistema que permite a las empresas centralizar el pago y el control de gasto de combustible para su flota de vehículos.

---
## Contenidos

- [Integrantes](#Integrantes)
- [Actores (y Entidades)](#actores-y-entidades)
    - [Administrador de Empresa](#administrador-de-empresa)
    - [Empresa Handler](#empresa-handler)
    - [Administrador Regional](#administrador-regional)
    - [Estación de Servicio](#estación-de-servicio)
    - [Surtidor](#surtidor)
    - [Terminal YPF](#terminal-ypf)
    - [Tarjeta Ruta](#tarjeta-ruta)
    - [Solicitud Carga](#solicitud-carga)
    - [Gasto](#gasto)
- [Casos de Interes](#casos-de-interes)
- [Protocolo de Comunicación](#protocolo-de-comunicación)
- [Diagramas de threads y procesos](#Diagramas-de-threads-y-procesos)
- [Mejoras](#Mejoras)

---
## Integrantes

| Name                             | Student ID | Email                  | GitHub profile                                        |
| -------------------------------- | ---------- | ---------------------- | ----------------------------------------------------- |
| Franco Ricciardo Calderaro       | 109907     | fricciardo@fi.uba.ar   | [FrancoRicciardo](https://github.com/FrancoRicciardo) |
| Florencia Natalia Pratto         | 110416     | fnpratto@fi.uba.ar     | [fnpratto](https://github.com/fnpratto)               |
| Matias Agustin Ferrero Cipolla   | 109886     | mferreroc@fi.uba.ar    | [matias-ferrero](https://github.com/matias-ferrero)   |
| Jesabel Melissa Soledad Pugliese | 110860     | jpugliese@fi.uba.ar    | [jesapugliese](https://github.com/jesapugliese)       |

---
## Actores (y Entidades)

<img src="./docs/diagramas/DiagActores.png">

*Figura: Diagrama de actores.*

---

<img src="./docs/diagramas/Diagramadeentidadesprincipales.png">

*Figura: Diagrama de entidades.*

---
### Administrador de Empresa
**Finalidad:**
Su rol es ser el intermediario entre nuestro sistema y la empresa. Este va establecer los límites de la tarjeta de cada trabajador, el límite total de la tarjeta de la empresa y el que va poder estar al tanto de sus cuentas.

**Estado Interno:**
```rust
struct AdminEmpresa {
    empresa_handler: Addr<EmpresaHandler>,
    asociados: HashMap<u32, Addr<TarjetaRuta>> // id_tarjeta y su address
}
```
**Mensajes (hacia EmpresaHandler):**
- pedir_saldo_total() 
- cargar_saldo(monto)
- chequear_limite_tarjeta(id_tarjeta)
- establecer_saldo_vehículo(id, monto)
- visualizar_gastos()

<img src="./docs/diagramas/FlujoAdministradorEmpresa.png">

*Figura: Diagrama de flujo del Administrador de Empresa.*


---
### Empresa Handler
**Finalidad:**
Este es nuestra interfaz que va guardar la información de la empresa, tenemos datos en común con el administrador de la empresa como saldo_cuenta (que puede aumentar por el administrador o disminuir a fin de mes); y datos que solo nosotros podemos modificar como la queue. El nodo empresa va a recibir los gastos del admin regional de ypf, y a fin de mes se va descontar su saldo con respecto a los gastos. También, este actor reporta problemas con el límite de la empresa al AdminEmpresa. Luego, en un día aleatorio del mes se saldará la cuenta por si quedaron algunos gastos sin pagar.

**Estado Interno:**
```rust
struct EmpresaHandler {
    nombre: String,
    saldo_cuenta: f64, // min = 0
    asociados: HashMap<u32, Addr<TarjetaRuta>>, // k: id_tarjeta, v: address
    gastos: Queue<Gasto>,
    admin_empresa: Addr<AdminEmpresa>
}
```
**Mensajes (hacia AdminEmpresa):**
- mandar_saldo_total()
- avisar_de_correcta_carga_saldo()
- mandar_saldo_tarjeta()
- avisar_de_correcto_establecimiento_saldo()
- enviar_gastos_historicos()

**Mensajes (hacia AdminRegional):**
- avisar_nuevo_handler(Address)
- avisar_correcto_registro()

**Mensaje (hacia TarjetaRuta):**
- mandar_saldo_tarjeta()


<img src="./docs/diagramas/FlujoInicializacionEmpresaHandler.png">

*Figura: Diagrama de flujo del Empresa Handler.*

---
### Administrador Regional
**Finalidad:**
El administrador regional recibe los gastos de las estaciones de servicios y se los manda a sus respectivos "nodo empresa", es decir a cada EmpresaHandler correspondiente (puede ser por chunks o de forma individual; para minimizar mensajes en la red, podría ser por chunks). La direccion de la empresa va a aparecer en el pago (la tarjeta tiene el address)

**Estado Interno:**
```rust
struct AdminRegional {
    pagos_sin_procesar: Queue<Gasto>
}
```

**Mensaje (hacia EmpresaHandler):**
- mandar_empresa_pago()

**Mensaje (hacia EstacionDeServicio):**
- avisar_de_correcto_registro()

---
### Estación de Servicio
**Finalidad:**
El rol de la estación de servicio es recibir pedidos de carga, chequear el saldo y en caso de cumplirse se le informará al administrador regional el respectivo gasto. Sin embargo, si la Estación se encuentra desconectada (sin wifi, por ejemplo), al no poder enviarle los gastos a AdminRegional los comenzará a bufferear.

Lo detallamos de esta forma, como una entidad, para mejor entendimiento. No obstante, en el fondo una EstacionDeServicio sera representada como un Surtidor (Líder). 

**Estado Interno:**
```rust
struct EstacionDeServicio { // realmente es un Surtidor (Lider)
    surtidores: Queue<Addr<Surtidor>>,
    mailbox_solicitudes: Queue<SolicitudCarga>,
    gastos_buffereados: Queue<Gasto>,
    admin_regional: Addr<AdminRegional>
}
```
**Mensaje (hacia AdminRegional):**
- mandar_a_admin_pago()

**Mensajes (hacia Surtidor):**
- avisar_de_correcto_registro()

---
### Surtidor
**Finalidad:**
Sera la entidad encargada de satisfacer los pedidos de carga de los vehículos. Como tomamos la convención de la elección de un líder, será aquel líder quien vaya enviando los pedidos recibidos hacia el AdminRegional para aprobarlos. En su defecto, los Surtidores "comunes" solo se encargarán de satisfacer esos pedidos delegados. Y en caso de caerse de la red el lider, se convocará a una elección.

**Estado Interno:**
```rust
struct Surtidor {
    surtidores: Queue<Addr<Surtidor>>,
    mailbox_solicitudes: Queue<SolicitudCarga>,
    gastos_buffereados: Queue<Gasto>,
    admin_regional: Addr<AdminRegional>
}
```

**Mensaje (hacia EstacionDeServicio (Surtidor Lider)):**
- registrar_pago(codigo_operacion, id_empresa, id_tarjeta, gasto, fecha) 

**Mensaje (hacia otro Surtidor):**
- seleccionar_estacion_de_servicio()

**Mensaje (hacia TerminalYPF):**
- avisar_de_disponibilidad()

---
### Tarjeta Ruta
**Finalidad:**
Cada vehículo va a tener su tarjeta ruta, el cual su límite puede estar establecido por el administrador de la empresa o sin límite. Este limite va ser chequeado por EstacionDeServicio (Surtidor Lider) y en caso de no tener el saldo suficiente para hacer la transaccion se lo rechazará y no se registrará ese gasto. 

**Estado Interno:**
```rust
struct TarjetaRuta {
    id_tarjeta: u32,
    id_empresa: u32,
    empresa: Addr<EmpresaHandler>
}
```

**Mensaje (hacia EmpresaHandler):**
- iniciar_operacion()

**Mensaje (hacia TerminalYPF):**
- cargar_nafta(codigo_operacion, id_empresa, id_tarjeta, litros, limite) → gasto // puede ser negativo (no se pude efectivisar), o positivo (todo en orden)

<img src="./docs/diagramas/FlujoVehiculo.png">

*Figura: Diagrama del flujo Vehiculo.*

---
### Terminal YPF
**Finalidad:**
Este actor cumplirá el rol de ser la interfaz para el cliente que quiera venir con su tarjeta y cargar nafta. Esta terminal se encargará de ir delegando los pedidos recibidos hacia los surtidores disponibles, para que los vayan procesando.

**Estado Interno:**
```rust
struct TerminalYPF {
    surtidores: Queue<Addr<Surtidor>>,
    cliente_a_delegar: Queue<SolicitudCarga>
}
```

**Mensaje (hacia Surtidor):**
- procesar_pago(codigo_operacion, id_empresa, id_tarjeta, litros, limite, address_tarjeta)

---
### Solicitud Carga
Esta será una simple estructura (no actor) que nos ayudará a representar mejor un pedido de nafta de un cliente y éste viaje entre los distintos actores.

```rust
struct SolicitudCarga {
    cod_operacion: enum,
    id_tarjeta: u32,
    id_empresa: u32,
    litros: f64,
    cliente: Addr<TarjetaRuta>
}
```

---
### Gasto
Esta será una simple estructura (no actor) que nos ayudará a representar mejor un Gasto para que sea almacenado en los datos históricos y en la información que viaje entre los distintos actores.

```rust
struct Gasto {
    id_tarjeta: u32,
    id_empresa: u32,
    total: f64,
    fecha: Date
}
```
<img src="./docs/diagramas/FlujoRegistroGasto.png">

*Figura: Diagrama de Flujo Registro Gasto.*

---
<img src="./docs/diagramas/FlujoRegistroEstacionSinWifi.png">

*Figura: Diagrama de Flujo Registro Gasto cuando Estacion de Servicio esta desconectada.*

---
## Casos de Interés

A continuación se describen los comportamientos esperados y las medidas de tolerancia a fallos propuestas ante la caída momentánea de distintos nodos del sistema. Para cada caso se indica el efecto observable, las acciones automáticas esperadas y recomendaciones de diseño para minimizar la pérdida de servicio o datos.

1. Tarjeta
    - Comportamiento: si la tarjeta pierde conexión momentáneamente, no podrá iniciar la operación de carga hasta restaurarse la conectividad.
    - Acción: la operación debe reintentarse automáticamente desde el cliente (tarjeta)

2. TerminalYPF (single point of failure)
    - Comportamiento: la indisponibilidad de esta TerminalYPF puede bloquear momentáneamente la entrada de nuevos pedidos de los clientes.
    - Acción: la operación debe reintentarse automáticamente desde el cliente (tarjeta)

3. Surtidor
    - Comportamiento: cuando una tarjeta solicita cargar_nafta(), la solicitud se envía a la TerminalYPF quién delega ducho pedido a un surtidor. No obstante, si surtidor no puede satisfacer ese pedido, mediante un timeout o avisando que no puede, simplemente se delegará el pedido a otro surtidor.
    - Acción: implementar timeouts de liveness en la TerminalYPF; al expirar, el coordinador local (TerminalYPF) pregunta a otros surtidores disponibles hasta encontrar uno libre y delegar la solicitud, transfiriendo el address de la tarjeta y el estado mínimo necesario.

4. Estación de Servicio (Surtidor Líder)
    - Comportamiento Caida: la caída del surtidor líder implica que otro surtidor debe asumir su rol para mantener la prestación del servicio en la estación.
        - Acción: ejecutar un algoritmo de elección de líder (bully) para seleccionar un nuevo líder.
    
    - Comportamiento Desconexión: ante la desconexión del surtidor líder, los pagos recibidos en la estación se acumulan localmente (se aceptan y se marcan como pendientes). Al restablecerse la conectividad, la estación reenviará los pagos acumulados al Administrador Regional para su procesamiento.
        - Acción:
            - Encolar los pagos localmente 
            - Al reconectar, reenviar los pagos en orden, confirmando recepción por parte del AdminRegional antes de eliminar del log local.
            - El AdminRegional/EmpresaHandler debe procesar con comprobaciones idempotentes y deduplicación para evitar efectos por reintentos.
            - Notificar a administradores y registrar eventos de reconciliación para auditoría.
            - Mitigación de borde: en casos raros la acumulación y el procesamiento retrasado pueden provocar que, al aplicar los pagos en el EmpresaHandler, el saldo de la cuenta pase a negativo. Dado que es un escenario poco probable y de bajo riesgo, se define en el contrato que ciertos pagos retrasados podrán generar un saldo negativo temporal únicamente en este caso. 

5. Administrador Regional
    - Comportamiento: si un administrador regional deja de estar disponible, las estaciones o surtidores deben reenrutar los reportes de pago a otro administrador regional.
    - Acción: mantener una lista ordenada (o categorizada por proximidad) de administradores regionales; ante fallo, seleccionar el siguiente en la lista e intentar entrega. Al mismo tiempo, encolar mensajes localmente hasta confirmación de recepción.
    - Definir en etapa de implementacion criterios de ordenamiento.

6. Empresa Handler (single point of failure)
    - Comportamiento: la indisponibilidad del EmpresaHandler puede bloquear la contabilización y el descuento de gastos; por su rol concentrador, se considera un punto crítico.
    - Alternativa a definir en implementacion: desplegar siempre una réplica de respaldo (hot standby) que reciba replicación de estado (saldo_cuenta, cola de gastos, asociados). Mientras el primario está activo, los mensajes entrantes se encolan en el handler principal; ante fallo, promover la réplica y reencaminar la cola.

7. Administrador de la empresa
    - Comportamiento: siendo un actor externo al núcleo de procesamiento, su indisponibilidad no nos incumbe
    - Acción: operaciones administrativas deben poder reintentarse y registrarse para posterior reconciliación cuando el administrador vuelva a estar disponible.

---
## Protocolo de Comunicación
Cada actor:
- Tiene una dirección (Addr< T>) que permite enviarle mensajes.
- Procesa un mensaje a la vez, asegurando exclusión mutua implícita. (Mail box)
- Puede enviar mensajes a otros actores usando sus direcciones.
- Se comunican de manera asíncrona (no bloqueante).
- Comunicación via TCP para nodos distribuidos (por ej: entre estaciones/regionales), salvo los surtidores que será UDP (para la elección de bully y demás)

**Observación:**
Estamos investigando crates que implementen el protocolo QUIC para lograr un buen trade off entre performance y la Reliability de los paquetes en la red. Además, que no se establezca una conexión entre Surtidores nos hará la implementación un poco más elegante ya que si utilizaramos TCP aquí, todos los Surtidores deberían estar conectados entre sí (lo cual pensamos que no es lo más escalable).
| **Mensaje** | **Emisor** | **Receptor** | **Protocolo** | **Payload** | **Propósito** |
| :-- | :-- | :-- | :-- | :-- | :-- |
| **pedir_saldo_total** | <span style="color:gray">AdminEmpresa</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(u32) Longitud`, `(enum) Código` | Solicita el saldo total disponible de la empresa. |
| **cargar_saldo** | <span style="color:gray">AdminEmpresa</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(f64) Monto` | Instruye a la empresa a cargar un monto específico en su cuenta. |
| **chequear_limite_tarjeta** | <span style="color:gray">AdminEmpresa</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(u32) Id_tarjeta` | Solicita verificar el límite asignado a una tarjeta. |
| **establecer_saldo_vehiculo** | <span style="color:gray">AdminEmpresa</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(u32) Id_tarjeta`, `(f64) Monto` | Define o actualiza el saldo disponible de un vehículo. |
| **visualizar_gastos** | <span style="color:gray">AdminEmpresa</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(Date) Fecha` | Solicita el histórico de gastos de la empresa de un mes especificado. |
| **solicitar_servicio** | <span style="color:gray">AdminEmpresa</span> | Acceptor (Servidor Central) | TCP | `TcpStream::connect()` | Inicia la conexión TCP con el servidor central. |
| **mandar_saldo_total** | <span style="color:red">EmpresaHandler</span> | <span style="color:gray">AdminEmpresa</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(f64) Saldo` | Devuelve al administrador el saldo total actual de la empresa. |
| **mandar_saldo_tarjeta** | <span style="color:red">EmpresaHandler</span> | <span style="color:gray">AdminEmpresa</span> | TCP | `(u32) Longitud`, `(enum) Código`, `(u32) Id_tarjeta`, `(f64) Saldo` | Envía al administrador el saldo actual de una tarjeta. |
| **avisar_de_correcta_carga_saldo** | <span style="color:red">EmpresaHandler</span> | <span style="color:gray">AdminEmpresa</span> | TCP | `(enum) Código` | Confirma que la carga de saldo fue procesada correctamente. |
| **avisar_de_correcto_establecimiento_saldo** | <span style="color:red">EmpresaHandler</span> | <span style="color:gray">AdminEmpresa</span> | TCP | `(enum) Código`, `(u32) Id_tarjeta` | Confirma que el saldo de la tarjeta fue actualizado correctamente. |
| **enviar_gastos_historicos** | <span style="color:red">EmpresaHandler</span> | <span style="color:gray">AdminEmpresa</span> | TCP | `(u32) Longitud`, `(enum) Código`, `Queue<Gasto>` | Devuelve al administrador el listado de gastos históricos. |
| **avisar_correcto_registro** | <span style="color:red">EmpresaHandler</span> | <span style="color:purple">AdminRegional</span> | TCP | `(enum) Código`, `(string) Address` | Notifica que el registro de la empresa fue exitoso. |
| **avisar_nuevo_handler** | <span style="color:red">EmpresaHandler</span> | <span style="color:purple">AdminRegional</span> | TCP | `(u32) Longitud`, `(string) Address` | Informa al administrador regional la dirección del nuevo *handler* de una empresa. |
| **mandar_saldo_tarjeta** | <span style="color:red">EmpresaHandler</span> | <span style="color:orange">TarjetaRuta</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_tarjeta`, `(f64) Saldo` | Informa a la tarjeta su saldo disponible. |
| **mandar_empresa_pago** | <span style="color:purple">AdminRegional</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_empresa`, `(u32) Id_tarjeta`, `(f64) Gasto`, `(Date) Fecha` | Envía un pago procesado hacia la empresa correspondiente. |
| **avisar_de_correcto_registro** | <span style="color:purple">AdminRegional</span> | <span style="color:green">EstacionDeServicio</span> | TCP | `(enum) Código`, `(string) Address` | Confirma que la estación de servicio fue registrada correctamente. |
| **mandar_a_admin_pago** | <span style="color:green">EstacionDeServicio</span> | <span style="color:purple">AdminRegional</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_empresa`, `(u32) Id_tarjeta`, `(f64) Gasto`, `(Date) Fecha` | Reporta los pagos acumulados al administrador regional. |
| **procesar_pago** | <span style="color:green">EstacionDeServicio</span> | <span style="color:blue">Surtidor</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) id_empresa`, `(u32) id_tarjeta`, `(f64) litros`, `(f64) limite`, `(string) Address` | Le asigna a un surtidor un cliente para atender. |
| **avisar_de_correcto_registro** | <span style="color:green">EstacionDeServicio</span> | <span style="color:blue">Surtidor</span> | UDP | `(enum) Código`, `(u32) Longitud` | Confirma al surtidor que su registro en la estación fue exitoso. Puede retornar dos códigos distintos según el estado de la EstacionDeServicio (conectado o desconectado) |
| **registrar_pago** | <span style="color:blue">Surtidor</span> | <span style="color:green">EstacionDeServicio (Líder)</span> | UDP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_empresa`, `(u32) Id_tarjeta`, `(f64) Gasto`, `(Date) Fecha` | Registra un gasto local en la estación de servicio (surtidor líder). |
| **seleccionar_estacion_de_servicio** | <span style="color:blue">Surtidor</span> | <span style="color:blue">Surtidor</span> | UDP | `(enum) Código`, `(u32) Longitud` | Coordina la elección de un nuevo líder entre surtidores. |
| **avisar_de_disponibilidad** | <span style="color:blue">Surtidor</span> | <span style="color:black">TerminalYPF</span> | UDP | `(enum) Código`, `(u32) Longitud`| El Surtidor le responderá a la terminal si puede (o no) encargarse de un pedido en ese instante. |
| **devolver_gasto** | <span style="color:blue">Surtidor</span> | <span style="color:orange">TarjetaRuta</span> | UDP | `(enum) Código`, `(u32) Longitud`,`(f64) Gasto`| Returnará el gasto realizado hacia la tarjeta cliente. |
| **iniciar_operacion** | <span style="color:orange">TarjetaRuta</span> | <span style="color:red">EmpresaHandler</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_tarjeta` | Inicia una solicitud de validación de carga. |
| **cargar_nafta** | <span style="color:orange">TarjetaRuta</span> | <span style="color:black">TerminalYPF</span> | TCP | `(enum) Código`, `(u32) Longitud`, `(u32) Id_empresa`, `(u32) Id_tarjeta`, `(f64) Litros`, `(f64) Límite` | Solicita la carga de combustible; puede ser aceptada o rechazada. |

--- 
# Diagramas de threads y procesos

En esta sección se muestran los diagramas que ilustran la organización de hilos y procesos en los distintos componentes del sistema y el flujo de inicialización del servidor.

<img src="./docs/diagramas/DiagThreads.png">

*Figura: Diagrama de threads y procesos.*

---

<img src="./docs/diagramas/FlujoInicializacion.png">

*Figura: Diagrama de flujo de inicializacion del server.*

---
# Mejoras
Evitar saturar la red y las colas con mensajes individuales por cada pago.
Reducir overhead de conexión/handshake y número de operaciones de I/O.

Propuesta (básica):
Agrupar pagos en bloques (chunks) antes de enviarlos desde Estación de servicios al Administrador Regional  y hacia el EmpresaHandler.

<img src="./docs/diagramas/mejoras.png">

*Figura: Diagrama del flujo de gastos con chunks.*
