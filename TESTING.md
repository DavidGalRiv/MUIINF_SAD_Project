# Estrategia de pruebas

Este proyecto valida el operador en dos niveles: pruebas unitarias de la decisión de escala y pruebas de aceptación sobre un cluster kind con NATS.
La prueba de aceptación es la fuente de verdad para el contrato, porque comprueba la API, Kubernetes, JetStream y el comportamiento temporal.

## Prerrequisitos

- Docker con al menos 4 GB disponibles.
- kind v0.33.0 o posterior.
- kubectl 1.36 o posterior.
- Node 22 o posterior.
- El contexto actual de kubectl debe apuntar al cluster que se va a probar.

La implementación TypeScript se compila con `npm run build`. Los tests se ejecutan con `npm test`.

## Pruebas unitarias

Desde `operator/ts`:

```bash
npm run build
npm test
```

`scaling.test.ts` prueba tres casos de `computeScaling`:

1. Inicialización con backlog cero: se usa el mínimo.
2. Aumento inmediato y clampado al máximo.
3. Espera del cooldown, conservación de réplicas y descenso al mínimo.

La función recibe `spec`, estado previo, backlog y tiempo actual. No mantiene estado global, por lo que el test también sirve para verificar que el cooldown puede reconstruirse desde el estado persistido.

## Preparación del cluster

Desde la raíz del repositorio:

```bash
./cluster/setup.sh
./worker/build.sh
./deploy.sh
```

`cluster/setup.sh` crea el cluster `termproject`, NATS y el stream `JOBS`. `worker/build.sh` crea las imágenes `sad/worker:1.0` y `sad/idle:1.0`. `deploy.sh` construye y carga la imagen del operador, aplica el CRD y los manifiestos, y reinicia el Deployment del operador.

## Verificación global

Para comprobar que todo funciona de extremo a extremo, desde la raíz del repositorio se debe ejecutar:

```bash
./grading/tests.sh
```

Este script debe ser la comprobación final de la instalación y el funcionamiento completo del proyecto. Debe ejecutarse después de preparar el cluster, construir las imágenes y desplegar el operador.

Para ejecutar solo una parte de la prueba de aceptación:

```bash
ONLY="T1 T2" ./grading/tests.sh
```

## Matriz de aceptación

| Test | Qué verifica |
|---|---|
| T1 | CRD establecido, defaults, rechazo de campos inválidos y stream inmutable |
| T2 | Creación del Deployment, ownerReference, variables de entorno, mínimo y consumer |
| T3 | Fórmula de escala, clamp al máximo, status.pending y Event |
| T4 | Espera del cooldown antes de bajar al mínimo |
| T5 | Reparación de drift de réplicas, recreación del Deployment y consumer |
| T6 | Finalizer, borrado del consumer y garbage collection del Deployment |
| T7 | Reinicio del operador durante el cooldown sin reiniciar la demora |
| T8 | NATS caído, condición Degraded, recuperación y ausencia de reinicio del operador |
| T9 | observedGeneration, columnas de impresión y ausencia de escrituras en idle |


## Comandos de diagnóstico

Durante una ejecución se pueden consultar:

```bash
kubectl -n default get wp
kubectl -n default get wp thumbnails -o yaml
kubectl -n default get deploy thumbnails-workers -o yaml
kubectl -n workerpool-system logs deploy/workerpool-operator
kubectl -n nats exec deploy/nats-box -- nats consumer info JOBS default-thumbnails
```

Para verificar una prueba concreta:

```bash
ONLY="T7" ./grading/tests.sh
```

El test T7 fuerza la eliminación de los pods del operador. Debe esperar a que el nuevo pod vuelva a estar listo y comprobar que `scaleDownSince` persiste en el status del WorkerPool.

## Criterios de éxito y limpieza

Una ejecución válida muestra `TOTAL 50 / 50`. Los tests deben pasar con nombres, namespaces, sujetos y tiempos distintos de los valores por defecto. Después de la prueba:

```bash
./undeploy.sh
```

`undeploy.sh` elimina los WorkerPools, espera el borrado de consumers mediante el finalizer y elimina el operador, RBAC, namespace y CRD. Si el finalizer no puede completar, aplica un fallback limitado a retirar el finalizer.

## Limitaciones de la cobertura

- Las pruebas de integración usan `grading/tests.sh` y el contexto actual de kubectl.
- El test de NATS solo prueba que NATS se cae y vuelve.
- La suite no prueba los stretch goals ni revisa automáticamente el RBAC.