package itmo.highload;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.util.Random;

public class Generate {

    public static void main(String[] args) throws IOException {
        String[] types = {"view", "click", "add_to_cart", "purchase", "refund"};
        long[] counts = new long[types.length];
        long[] cents = new long[types.length];
        String[] dates = new String[90];
        for (int day = 0; day < dates.length; day++) {
            dates[day] = LocalDate.of(2026, 1, 1).plusDays(day) + "T12:00:00";
        }

        long bytes = 0;
        long bad = 0;
        Random random = new Random(2026);
        try (BufferedOutputStream out = new BufferedOutputStream(Files.newOutputStream(Paths.get(args[0])))) {
            for (long id = 1; ; id++) {
                int type = random.nextInt(types.length);
                long amount = type < 2 ? 0 : random.nextInt(100000) + 1;
                String row = id % 65536 == 0 ? "broken," + id :
                        id + "," + (1 + random.nextInt(100000)) + "," + types[type] + "," +
                        dates[random.nextInt(dates.length)] + "," + BigDecimal.valueOf(amount, 2);
                byte[] line = (row + "\n").getBytes(StandardCharsets.US_ASCII);
                if (bytes + line.length > 256L * 1024 * 1024) {
                    break;
                }
                out.write(line);
                bytes += line.length;
                if (id % 65536 == 0) {
                    bad++;
                } else {
                    counts[type]++;
                    cents[type] += amount;
                }
            }
        }
        System.out.println("bytes\t" + bytes);
        System.out.println("bad_rows\t" + bad);
        for (int i = 0; i < types.length; i++) {
            System.out.println(types[i] + "\t" + counts[i] + "\t" + BigDecimal.valueOf(cents[i], 2));
        }
    }

}
