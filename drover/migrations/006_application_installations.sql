CREATE TABLE IF NOT EXISTS `drover_application_installations` (
  `id` CHAR(36) NOT NULL,
  `cluster_id` CHAR(36) NOT NULL,
  `template_id` VARCHAR(63) NOT NULL,
  `template_version` VARCHAR(32) NOT NULL,
  `state` VARCHAR(16) NOT NULL,
  `action` VARCHAR(16) NOT NULL,
  `step` VARCHAR(64) NOT NULL,
  `error_code` VARCHAR(64) NULL,
  `operation_id` CHAR(36) NULL,
  `sealed_inputs` TEXT NULL,
  `input_hash` VARCHAR(64) NULL,
  `created_at` DATETIME(6) NOT NULL,
  `updated_at` DATETIME(6) NOT NULL,
  `finished_at` DATETIME(6) NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_application_cluster_template` (`cluster_id`, `template_id`),
  CONSTRAINT `fk_application_cluster` FOREIGN KEY (`cluster_id`) REFERENCES `k3s_clusters` (`id`) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

ALTER TABLE `drover_operations` DROP CONSTRAINT IF EXISTS `ck_drover_op_kind`;
ALTER TABLE `drover_operations` ADD CONSTRAINT IF NOT EXISTS `ck_drover_op_kind` CHECK (`kind` IN ('create', 'scale', 'nodegroup_reconcile', 'delete', 'rotate_certificates', 'reconcile', 'reauthorize', 'application_template'));
