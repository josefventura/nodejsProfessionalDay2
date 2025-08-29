// const fsPromises = require('fs/promises'); // comment this for test purposes
const os = require('os');

// Sistema de cola de tareas con prioridades
class ColaTareasPrioritarias {
  constructor() {
    this.colaAlta = [];
    this.colaMedia = [];
    this.colaBaja = [];
    this.colaReintentos = [];
    this.procesando = false;
    this.estadisticas = {
      procesadas: 0,
      errores: 0,
      tiempoTotal: 0,
      reintentos: 0
    };
    this.maxReintentos = 3;
    this.baseDelay = 100; // <--ms
    this.throttleTimeOut = null; 
  }

  agregarTarea(tarea, prioridad = 'media', intentos = 0) {
    const tareaConMetadata = {
      id: Date.now() + Math.random(),
      tarea,
      prioridad,
      timestamp: Date.now(),
      intentos
    };

    switch (prioridad) {
      case 'alta':
        this.colaAlta.push(tareaConMetadata);
        break;
      case 'baja':
        this.colaBaja.push(tareaConMetadata);
        break;
      default:
        this.colaMedia.push(tareaConMetadata);
    }

    // Usar setImmediate para no bloquear el Event Loop actual
    setImmediate(() => this.procesarSiguiente());
  }

  async procesarSiguiente() {
    if (this.procesando) return;

    const siguiente = this.obtenerSiguienteTarea();
    if (!siguiente) return;

    this.procesando = true;
    const inicioTarea = Date.now();

    try {
      console.log(`Procesando tarea ${siguiente.id} (prioridad: ${siguiente.prioridad})`);
      
      // Ejecutar tarea de forma asíncrona
      const resultado = await siguiente.tarea();
      
      const duracion = Date.now() - inicioTarea;
      this.estadisticas.procesadas++;
      this.estadisticas.tiempoTotal += duracion;
      
      console.log(`Tarea ${siguiente.id} completada en ${duracion}ms`);
      
    } catch (error) {
      this.estadisticas.errores++;
      console.error(`Error en tarea ${siguiente.id}:`, error.message);

      if(siguiente.intentos < this.maxReintentos) {
        this.estadisticas.reintentos++;
        siguiente.intentos++;
        this.colaReintentos.push(siguiente);
        console.log(`Reintentando tarea ${siguiente.id} (intento ${siguiente.intentos})`);
      } else {
         console.log(`Tarea ${siguiente.id} falló definitivamente tras ${this.maxRetries} intentos`);
      }
    } finally {
      this.procesando = false;
      this.aplicarThrottling();
    }
  }

  aplicarThrottling() {
    const tareasPendientes = this.colaAlta.length + this.colaMedia.length + this.colaBaja.length + this.colaReintentos.length;
    let delay = this.baseDelay;

    if (tareasPendientes > 20) {
        delay = this.baseDelay * 5;
    } else if (tareasPendientes > 10) {
        delay = this.baseDelay * 2;
    }

    const cargaCpu = os.loadavg()[0] / os.cpus().length;
     if (cargaCpu > 0.7) {
        delay *= 2;
     }
     clearTimeout(this.throttleTimeOut);
        this.throttleTimeOut = setTimeout(() => {
            this.procesarSiguiente();
        }, delay);
  }

  obtenerSiguienteTarea() {
    if (this.colaAlta.length > 0) {
      return this.colaAlta.shift();
    }
    if (this.colaMedia.length > 0) {
      return this.colaMedia.shift();
    }
    if (this.colaBaja.length > 0) {
      return this.colaBaja.shift();
    }
    if (this.colaReintentos.length > 0) {
        return this.colaReintentos.shift();
    }

    return null;
  }

  obtenerEstadisticas() {
    const promedio = this.estadisticas.procesadas > 0 
      ? this.estadisticas.tiempoTotal / this.estadisticas.procesadas 
      : 0;

    return {
      ...this.estadisticas,
      tiempoPromedio: Math.round(promedio),
      tareasPendientes: this.colaAlta.length + this.colaMedia.length + this.colaBaja.length
    };
  }
}
module.exports = { ColaTareasPrioritarias };