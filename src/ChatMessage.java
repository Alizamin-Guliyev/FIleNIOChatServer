import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class ChatMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String senderName;
    private final String content;
    private final String timestamp;

    private transient String sessionToken;

    public ChatMessage(String senderName,
                       String content,
                       String sessionToken) {

        this.senderName = senderName;
        this.content = content;

        this.timestamp = LocalDateTime.now()
                .format(DateTimeFormatter.ofPattern(
                        "yyyy-MM-dd HH:mm:ss"
                ));

        this.sessionToken = sessionToken;
    }

    public String getSenderName() {
        return senderName;
    }

    public String getContent() {
        return content;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public String getSessionToken() {
        return sessionToken;
    }

    public void setSessionToken(String sessionToken) {
        this.sessionToken = sessionToken;
    }

    @Override
    public String toString() {
        return "[" + timestamp + "] "
                + senderName + ": "
                + content;
    }
}