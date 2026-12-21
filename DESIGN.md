# Diseño del operador WorkerPool

## Introducción

Este documento describe el diseño del operador desarrollado para gestionar recursos `WorkerPool` en Kubernetes. El operador se ha implementado en TypeScript y utiliza la librería oficial `@kubernetes/client-node` para interactuar con el API de Kubernetes y las librerías NATS para comunicarse con JetStream.

El objetivo principal es sustituir la configuración manual de los workers por un recurso declarativo. A partir de un `WorkerPool`, el operador debe crear y mantener un Deployment, asegurar la existencia del consumer JetStream correspondiente y ajustar el número de workers según el backlog.

## Diseño del API

El recurso pertenece al grupo `project.sad.upv.es/v1alpha1`, tiene alcance namespaced y utiliza el nombre corto `wp`. El CRD define una schema estructural y valida los datos antes de que sean almacenados por el API server.

Los campos `image`, `stream` y `filterSubject` son obligatorios. Los campos restantes tienen valores por defecto: `minReplicas=0`, `maxReplicas=5`, `targetPendingPerReplica=50` y `scaleDownDelaySeconds=60`. Las restricciones OpenAPI impiden valores fuera de los rangos definidos y una regla CEL garantiza que `minReplicas <= maxReplicas`.

La regla CEL sobre `stream` impide modificar este campo una vez creado el objeto. Esta decisión evita que un pool cambie de stream sin cambiar el consumer externo asociado. El CRD también habilita el subrecurso `status`, el subrecurso `scale` y las columnas `REPLICAS`, `PENDING`, `READY` y `AGE`.

Además del contrato obligatorio, se han añadido los campos `paused`, `replicas` y `replicasOverrideSeconds`. El primero permite congelar el autoscaling sin eliminar recursos. El segundo proporciona un override manual compatible con `kubectl scale`, mientras que el tercero define cuánto tiempo permanece activo dicho override.

El estado contiene el tamaño decidido, el backlog observado, `lastScaleTime`, `observedGeneration` y los campos necesarios para recordar el cooldown y el override. Las condiciones `ConsumerReady`, `Degraded` y `Ready` indican el estado del consumer, el funcionamiento global y la disponibilidad de los workers.

## Flujo de reconciliación

El operador utiliza informers para observar los cambios en los `WorkerPool` y en sus Deployments. Las claves `namespace/name` se envían a una cola que deduplica eventos y evita procesar una misma clave simultáneamente. Los errores se reintentan mediante backoff exponencial.

Cada reconciliación vuelve a leer el objeto desde Kubernetes. De este modo, el comportamiento es level-triggered: la decisión se obtiene del estado observado y no depende de variables locales que puedan perderse al reiniciar el pod.

El proceso seguido es el siguiente:

1. Si el `WorkerPool` ya no existe, la reconciliación termina.
2. Si el recurso está siendo eliminado, se intenta borrar el consumer JetStream. El finalizer `project.sad.upv.es consumer` solo se elimina cuando el consumer ha desaparecido.
3. En los recursos activos, el finalizer se añade antes de crear recursos externos.
4. Se comprueba el stream y se asegura la existencia del consumer durable `<namespace>-<pool>`, con ack explícito y el filtro configurado.
5. Se obtiene el backlog mediante `num_pending + num_ack_pending`.
6. Se calcula el número de réplicas y se reconcilia el Deployment `<pool>-workers`.
7. El status se escribe únicamente si el estado calculado ha cambiado.
8. La reconciliación se programa de nuevo cada dos segundos para consultar el backlog aunque no exista ningún evento de Kubernetes.

El Deployment tiene un ownerReference controlador al `WorkerPool`. Si el Deployment falta, se crea; si existe, se conservan sus campos de Kubernetes y se modifican en sitio la imagen, las variables `NATS_URL`, `STREAM` y `CONSUMER`, las réplicas y el ownerReference. Así, una edición manual o la eliminación del Deployment son detectadas y reparadas.

## Autoscaling

La decisión de escala se calcula mediante una función pura que recibe el spec, el status anterior, el backlog y el instante actual. La fórmula utilizada es:

```text
desired = clamp(ceil(backlog / targetPendingPerReplica), minReplicas, maxReplicas)
```

Los aumentos de demanda se aplican inmediatamente. Para disminuir el número de réplicas, el operador espera
`scaleDownDelaySeconds`; además, el instante inicial se guarda en `status.scaleDownSince`. Por tanto, si el operador se reinicia durante el cooldown, la siguiente reconciliación continúa usando el instante original.

Cuando `paused=true`, el operador mantiene el tamaño decidido y no cambia el cooldown. Si `spec.replicas` está presente, dicho valor tiene prioridad sobre el autoscaling durante el tiempo definido por `replicasOverrideSeconds`. Cuando el override expira, el operador elimina `spec.replicas` y vuelve a aplicar el cálculo normal.

Los cambios de `minReplicas` o `maxReplicas` se aplican de inmediato, porque el tamaño actual se vuelve a limitar a los nuevos valores. Cada decisión de escala genera un Event asociado al `WorkerPool`.

## Gestión de NATS y recuperación

La conexión NATS se abre con reconexión infinita y un intervalo de espera de un segundo. El operador distingue entre una falta de conexión y una respuesta rechazada por JetStream:

- `NatsUnreachable` indica que no existe conexión o que no se obtuvorespuesta.
- `StreamMissing` indica que el stream no existe.
- `ConsumerRejected` indica que JetStream rechazó el consumer.

En estos casos se establece `Degraded=True`, `Ready=False` y se conserva el último número de réplicas decidido. La reconciliación continúa programándose, de modo que el operador recupera automáticamente cuando NATS vuelve, sin necesidad de reiniciar el pod.

Si el consumer existe con otro filtro, se elimina y se vuelve a crear con la configuración correcta. Si el consumer ha sido eliminado manualmente, la siguiente reconciliación lo recrea.

Durante la eliminación del pool, el finalizer se conserva si NATS no responde. Esto evita que el recurso Kubernetes desaparezca dejando un consumer externo, aunque mantiene el pool en estado Terminating hasta que NATS vuelva.

## Robustez y escritura de estado

La reconciliación es idempotente: ejecutar varias veces la misma operación produce el mismo resultado observable. Los datos necesarios para el cooldown y el override se almacenan en el status, no en memoria.

Las escrituras de status solo se realizan cuando el estado calculado cambia. Esta decisión evita que el propio status genere un bucle continuo de reconciliaciones. El mismo criterio se aplica al Deployment.

Los conflictos HTTP 409 se consideran situaciones normales. Cuando aparecen, el controlador se vuelve a programar después de un intervalo corto y observa de nuevo el estado. Los demás errores de reconciliación usan backoff exponencial.

## Instalación y seguridad

El script `deploy.sh` construye la imagen `sad/workerpool-operator:1.0`, la carga en kind cuando corresponde, aplica el CRD y los manifiestos y reinicia el Deployment del operador. El script `undeploy.sh` elimina primero los `WorkerPool`, espera la ejecución de los finalizers y después elimina el operador, RBAC, namespace y CRD.

El operador se ejecuta en `workerpool-system` con su propio ServiceAccount. El ClusterRole contiene únicamente los grupos, recursos y verbos necesarios, sin permisos de cluster-admin ni verbos comodín.

El Deployment utiliza la estrategia `Recreate`. Dado que esta implementación TypeScript no usa leader election, esta estrategia evita que dos réplicas del operador reconcilien al mismo tiempo.

## Pruebas y limitaciones

Las pruebas unitarias verifican el estado inicial, el aumento inmediato, el clampado y el cooldown de `computeScaling`. El script `automatedTest.sh` crea el cluster, construye las imágenes, despliega el operador y ejecuta `grading/tests.sh`.

La implementación incluye el subrecurso `scale` y los campos necesarios para usar `kubectl scale`. También incorpora `paused` y el override temporal.

El archivo `deploy.sh` hace referencia a `config/validatingAdmissionPolicy.yaml`, aunque este manifiesto no está presente en el estado actual del repositorio. Por tanto, la política de admisión que rechaza imágenes con tag `:latest` todavía no está instalada.
