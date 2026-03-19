package com.jpmc.midascore;

import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.foundation.Incentive;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.UserRepository;
import com.jpmc.midascore.repository.TransactionSummaryRepository;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class TransactionListener {

    private final UserRepository userRepository;
    private final TransactionSummaryRepository transactionSummaryRepository;
    private final RestTemplate restTemplate;

    public TransactionListener(UserRepository userRepository,
                               TransactionSummaryRepository transactionSummaryRepository,
                               RestTemplate restTemplate) {
        this.userRepository = userRepository;
        this.transactionSummaryRepository = transactionSummaryRepository;
        this.restTemplate = restTemplate;
    }

    @KafkaListener(
            topics = "${general.kafka-topic}",
            groupId = "midas-consumer-group",
            properties = {
                    "spring.json.value.default.type=com.jpmc.midascore.foundation.Transaction",
                    "spring.json.trusted.packages=*",
                    "value.deserializer=org.springframework.kafka.support.serializer.JsonDeserializer"
            }
    )
    public void listen(Transaction transaction) {
        UserRecord sender = userRepository.findById(transaction.getSenderId());
        UserRecord recipient = userRepository.findById(transaction.getRecipientId());

        if (sender != null && recipient != null && sender.getBalance() >= transaction.getAmount()) {

            String url = "http://localhost:8080/incentive";
            Incentive incentive = restTemplate.postForObject(url, transaction, Incentive.class);
            float incentiveAmount = (incentive != null) ? incentive.getAmount() : 0f;


            sender.setBalance(sender.getBalance() - transaction.getAmount());
            recipient.setBalance(recipient.getBalance() + transaction.getAmount() + incentiveAmount);

            userRepository.save(sender);
            userRepository.save(recipient);
            transactionSummaryRepository.save(new TransactionRecord(sender, recipient, transaction.getAmount()));


            UserRecord wilbur = userRepository.findByName("wilbur");
            if (wilbur != null) {
                System.out.println("WILBUR_FINAL_BALANCE: " + wilbur.getBalance());
            }
        }
    }
}