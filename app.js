// Sistema de transferencia de archivos con progreso
const { pipeline, Transform } = require('stream');
const { ColaTareasPrioritarias } = require('./manejador-tareas');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib'); 



class MonitorProgreso extends Transform {
  constructor(tamaño, opciones = {}) {
    super();
    this.tamañoTotal = tamaño;
    this.bytesTransferidos = 0;
    this.inicioTiempo = Date.now();
    this.onProgress = opciones.onProgress || (() => {});
    this.intervalo = opciones.intervalo || 1000;
    
    this.timerProgreso = setInterval(() => {
      this.reportarProgreso();
    }, this.intervalo);
  }

  _transform(chunk, encoding, callback) {
    this.bytesTransferidos += chunk.length;
    this.push(chunk);
    callback();
  }

  reportarProgreso() {
    const porcentaje = Math.round((this.bytesTransferidos / this.tamañoTotal) * 100);
    const tiempoTranscurrido = (Date.now() - this.inicioTiempo) / 1000;
    const velocidad = this.bytesTransferidos / tiempoTranscurrido; // bytes/segundo
    const tiempoRestante = (this.tamañoTotal - this.bytesTransferidos) / velocidad;

    const progreso = {
      porcentaje,
      bytesTransferidos: this.bytesTransferidos,
      tamañoTotal: this.tamañoTotal,
      velocidad: Math.round(velocidad),
      tiempoRestante: Math.round(tiempoRestante),
      tiempoTranscurrido: Math.round(tiempoTranscurrido)
    };

    this.onProgress(progreso);
  }

  _destroy(error, callback) {
    if (this.timerProgreso) {
      clearInterval(this.timerProgreso);
    }
    callback(error);
  }
}

class GestorTransferencias {
  constructor() {
    this.transferenciasActivas = new Map();
  }

  async subirArchivo(rutaOrigen, rutaDestino, opciones = {}) {
    const transferId = `upload_${Date.now()}_${Math.random()}`;

        try {

        // Obtener tamaño del archivo
        const stats = await fs.promises.stat(rutaOrigen);
        const tamañoArchivo = stats.size;

        console.log(`Iniciando subida: ${path.basename(rutaOrigen)} (${tamañoArchivo} bytes)`);

        const monitorProgreso = new MonitorProgreso(tamañoArchivo, {
            onProgress: (progreso) => {
            console.log(`📤 Subida ${transferId}: ${progreso.porcentaje}% - ${progreso.velocidad} B/s - ETA: ${progreso.tiempoRestante}s`);
            },
            intervalo: opciones.intervaloProgreso || 500
        });

        this.transferenciasActivas.set(transferId, {
            tipo: 'upload',
            origen: rutaOrigen,
            destino: rutaDestino.endsWith('.gz') ? rutaDestino : rutaDestino + '.gz',
            monitor: monitorProgreso
        });

        await new Promise((resolve, reject) => {
            pipeline(
            fs.createReadStream(rutaOrigen),
            monitorProgreso,
            zlib.createGzip(),
            fs.createWriteStream(rutaDestino.endsWith('.gz') ? rutaDestino : rutaDestino + '.gz'),
            (error) => {
                this.transferenciasActivas.delete(transferId);
                
                if (error) {
                    console.error(`❌ Error en subida ${transferId}:`, error.message);
                    reject(error);
                } else {
                    console.log(`✅ Subida completada: ${transferId}`);
                    resolve();
                }
            }
            );
        });
        console.log(`Archivo comprimido guardado`);
        } catch (error) {
            console.error(`❌ Error iniciando subida:`, error.message);
            throw error;
        }
    }

  async descargarArchivo(rutaOrigen, rutaDestino, opciones = {}) {
    const transferId = `download_${Date.now()}_${Math.random()}`;
    const esComprimido = rutaDestino.endsWith('.gz');
    const destinoFinal = esComprimido ? rutaDestino.slice(0, -3) : rutaDestino;
    try {
      const stats = await fs.promises.stat(rutaOrigen);
      const tamañoArchivo = stats.size;

      console.log(`Iniciando descarga: ${path.basename(rutaOrigen)} (${tamañoArchivo} bytes)`);

      const monitorProgreso = new MonitorProgreso(tamañoArchivo, {
        onProgress: (progreso) => {
          console.log(`📥 Descarga ${transferId}: ${progreso.porcentaje}% - ${progreso.velocidad} B/s - ETA: ${progreso.tiempoRestante}s`);
        },
        intervalo: opciones.intervaloProgreso || 500
      });

      this.transferenciasActivas.set(transferId, {
        tipo: 'download',
        origen: rutaOrigen,
        destino: destinoFinal,
        monitor: monitorProgreso
      });
      if(esComprimido){
          await new Promise((resolve, reject) => {
            pipeline(
              fs.createReadStream(rutaOrigen),
              monitorProgreso,
                zlib.createGunzip(),
              fs.createWriteStream(destinoFinal),
              (error) => {
                this.transferenciasActivas.delete(transferId);
                
                if (error) {
                  console.error(`❌ Error en descarga ${transferId}:`, error.message);
                  reject(error);
                } else {
                  console.log(`✅ Descarga completada: ${transferId}`);
                  resolve();
                }
              }
            );
          });
        console.log(`Archivo comprimido descargado`);
      }else{
          await new Promise((resolve, reject) => {
            pipeline(
              fs.createReadStream(rutaOrigen),
              monitorProgreso,
              fs.createWriteStream(destinoFinal),
              (error) => {
                this.transferenciasActivas.delete(transferId);
                
                if (error) {
                  console.error(`❌ Error en descarga ${transferId}:`, error.message);
                  reject(error);
                } else {
                  console.log(`✅ Descarga completada: ${transferId}`);
                  resolve();
                }
              }
            );
          });
          console.log(`Archivo descomprimido guardado`);
      }

    } catch (error) {
      console.error(`❌ Error iniciando descarga:`, error.message);
      throw error;
    }
  }

  obtenerTransferenciasActivas() {
    return Array.from(this.transferenciasActivas.entries()).map(([id, info]) => ({
      id,
      tipo: info.tipo,
      origen: info.origen,
      destino: info.destino
    }));
  }

  async cancelarTransferencia(transferId) {
    const transferencia = this.transferenciasActivas.get(transferId);
    if (transferencia) {
      transferencia.monitor.destroy();
      this.transferenciasActivas.delete(transferId);
      console.log(`🚫 Transferencia cancelada: ${transferId}`);
    }
  }
}

// Ejemplo de uso
const gestor = new GestorTransferencias();

// Simular transferencias
async function ejemploUso() {
  
  try {
    const taskManager = new ColaTareasPrioritarias(); // 2 tareas concurrentes, 3 reintentos, 2s throttling
    
    taskManager.agregarTarea(async () => {
        await  gestor.subirArchivo('./archivo-grande.txt', './upload/archivo-grande');
        return 'Tarea alta completada';
    }, 'alta');
    taskManager.agregarTarea(async () => {
         gestor.descargarArchivo('./archivo-grande.txt', './download/archivo-copia.txt');
        return 'Tarea alta completada';
    }, 'media');
  } catch (error) {
    console.error('Error en transferencias:', error);
  }
}
ejemploUso();