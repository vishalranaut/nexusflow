package dev.nexusflow.model;

/**
 * Lifecycle states for a NexusFlow task.
 */
public enum TaskStatus {
    PENDING(false),
    QUEUED(false),
    RUNNING(false),
    RETRYING(false),
    COMPLETED(true),
    FAILED(true),
    CANCELLED(true),
    DEAD_LETTER(true);

    private final boolean terminal;

    TaskStatus(boolean terminal) {
        this.terminal = terminal;
    }

    public boolean isTerminal() {
        return terminal;
    }

    public boolean canTransitionTo(TaskStatus next) {
        if (next == null || this == next) {
            return false;
        }
        if (this.terminal) {
            return false;
        }
        return switch (this) {
            case PENDING -> next == QUEUED || next == RUNNING || next == CANCELLED || next == FAILED;
            case QUEUED -> next == RUNNING || next == CANCELLED || next == FAILED;
            case RUNNING -> next == COMPLETED || next == FAILED || next == RETRYING || next == CANCELLED;
            case RETRYING -> next == QUEUED || next == RUNNING || next == DEAD_LETTER || next == CANCELLED || next == FAILED;
            default -> false;
        };
    }

    public static TaskStatus fromString(String value) {
        if (value == null || value.isBlank()) {
            return PENDING;
        }
        return TaskStatus.valueOf(value.trim().toUpperCase());
    }
}
