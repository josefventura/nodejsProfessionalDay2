// test-streams.js
const { Readable } = require('stream');
const fs = require('fs');

// Crear archivo de prueba grande
const crearArchivoPrueba = (ruta, tamaño = 1024 * 1024) => {
  const data = 'A'.repeat(1024); // 1KB
  const chunks = Math.ceil(tamaño / 1024);
  
  const readable = Readable.from(async function* () {
    for (let i = 0; i < chunks; i++) {
      yield data;
    }
  }());
    const writable = fs.createWriteStream(ruta);

  return new Promise((resolve, reject) => {
    readable.pipe(writable)
      .on('finish', () => {
        console.log('Archivo de prueba creado.');
        resolve();
      })
      .on('error', reject);
  });
};
crearArchivoPrueba('./archivo-grande.txt', 10 * 1024 * 1024); // 10MB
