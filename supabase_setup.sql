-- Ejecutá esta única línea en el SQL Editor de Supabase para habilitar
-- la persistencia permanente de estrategias creadas con Gemini AI.
-- Hereda automáticamente los permisos actuales de la tabla bot_config.

ALTER TABLE bot_config
ADD COLUMN IF NOT EXISTS strategies_json jsonb;
