db = db.getSiblingDB('comercio_ud2');
db.productos.deleteMany({});
db.productos.insertMany([
  {sku:'P001', nombre:'Portátil', categoria:'Informatica', precio:850, stock:12, etiquetas:['oficina','movilidad']},
  {sku:'P002', nombre:'Ratón', categoria:'Informatica', precio:24, stock:65, etiquetas:['periferico']},
  {sku:'P003', nombre:'Teclado', categoria:'Informatica', precio:49, stock:30, etiquetas:['periferico']},
  {sku:'P004', nombre:'Silla', categoria:'Hogar', precio:140, stock:9, etiquetas:['oficina']},
  {sku:'P005', nombre:'Monitor', categoria:'Informatica', precio:189, stock:18, etiquetas:['pantalla','oficina']}
]);
print('Documentos: ' + db.productos.countDocuments({}));