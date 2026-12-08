package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// CommandProcessed проверяет, была ли команда с таким command_id уже обработана.
func (r *Repository) CommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := r.sb.Select("1").
		From("processed_commands").
		Where("command_id = ?", commandID).
		Prefix("SELECT EXISTS (").
		Suffix(")").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build query: %w", err)
	}
	var exists bool
	if err := r.db.Executor(ctx).QueryRow(ctx, query, args...).Scan(&exists); err != nil {
		return false, fmt.Errorf("execute query: %w", err)
	}
	return exists, nil
}

// RecordCommand записывает command_id и trip_id в processed_commands.
// Возвращает true, если строка вставлена, и false при конфликте по command_id.
func (r *Repository) RecordCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := r.sb.Insert("processed_commands").
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build query: %w", err)
	}
	tag, err := r.db.Executor(ctx).Exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("execute query: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
