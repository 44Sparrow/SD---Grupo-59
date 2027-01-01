public interface NotificationListener {
    void onTaskBlocked(String taskName);
    void onTaskResumed(String taskName);
    void onConnectionLost();
}
