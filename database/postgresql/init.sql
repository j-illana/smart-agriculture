-- Crear el usuario de la aplicación
CREATE ROLE smart_agriculture
    WITH LOGIN PASSWORD 'TU_CONTRASEÑA';

-- Crear la base de datos y asignar su propietario
CREATE DATABASE smart_agriculture
    OWNER smart_agriculture;