// Trabajar con la base de datos local creada en el laboratorio.
use('comercio_ud2');

// Mostrar tres productos para comprobar que existe la colección.
db.productos.find({}).limit(3);

// Buscar productos por categoría.
db.productos.find({ categoria: 'Informatica' });

// Agrupar los productos por categoría y contarlos.
db.productos.aggregate([
  { $group: { _id: '$categoria', total: { $sum: 1 } } },
  { $sort: { total: -1 } }
]);